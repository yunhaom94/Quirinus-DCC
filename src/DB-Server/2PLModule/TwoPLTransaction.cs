using System;
using System.Collections.Generic;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.TwoPLModule;

/// <summary>
/// Distributed 2PL transaction.
///
/// Each read/write acquires a lock (via TwoPLLockCoordinator) before proceeding.
/// Writes are buffered in WS; reads come from PersistentStorage (+ WS for own writes).
///
/// On Complete(): CommitReplicate — apply WS locally, broadcast Unlock-with-writes, ack the
///   client, but DEFER releasing locks until all replicas ack (synchronous replication: locks
///   stay held + non-woundable until the write is everywhere, so no peer can read a stale value).
/// On Abort(): AbortRelease (full-table local sweep + broadcast Unlock-with-null so any
///   lock granted but not yet in HeldWriteKeys/HeldReadKeys is also released, P0-2).
///
/// PriorityTid: stable priority value assigned once per client request, reused across
///   wound-retries (P1-3). Set by TwoPLTransactionManager from a pinned thread-local.
///
/// The Wounded flag is set by TwoPLLockCoordinator when another (older) transaction
/// wound this one. The query handler checks this before each retry.
/// </summary>
public class TwoPLTransaction : Transactions.Transaction
{
    public readonly WriteSet WS = new();
    public readonly ReadSet RS = new();

    public readonly int CoordinatorReplicaId;
    private readonly PersistentStorage _persistDb;
    private readonly TwoPLLockCoordinator _coordinator;

    // Held lock tracking for release on commit (keyed path)
    public readonly List<string> HeldWriteKeys = new();
    public readonly List<string> HeldReadKeys = new();

    // Wounded flag — set by coordinator when this txn should abort
    public volatile bool Wounded = false;

    // P1-3: stable priority tid for Wound-Wait ordering (assigned once per client request,
    // fixed across retries). Used by TwoPLLockCoordinator when building TwoPLPriority.
    public int PriorityTid;

    // Starvation fix: stable wall-clock start timestamp (UtcNow.Ticks) — the PRIMARY Wound-Wait
    // key. Pinned once per client request and reused across all wound-retries, so the txn ages
    // relative to newcomers on BOTH nodes (replica id is only a tie-breaker now). Without a
    // time-like primary key the lower-priority replica's txns are always "younger" and starve.
    public long PriorityTimestamp;

    public TwoPLTransaction(
        int tid,
        int coordinatorReplicaId,
        PersistentStorage persistDb,
        TwoPLLockCoordinator coordinator) : base(tid)
    {
        CoordinatorReplicaId = coordinatorReplicaId;
        _persistDb = persistDb;
        _coordinator = coordinator;
        PriorityTid = tid; // default: same as Tid; overridden by manager for retries
        PriorityTimestamp = DateTime.UtcNow.Ticks; // default; overridden by manager from pinned value
    }

    public override void Begin()
    {
        Status = TransactionStatus.Active;
        _coordinator.RegisterTransaction(this);
    }

    public override void Complete()
    {
        if (Status != TransactionStatus.Active)
            throw new InvalidOperationException($"2PL tx {Tid}: Complete called in non-Active state {Status}");
        if (Wounded)
            // Wounded after the last operation but before commit — abort, don't commit a doomed txn.
            throw new WoundedException($"2PL tx {Tid} wounded before commit", this);

        // Synchronous-replication commit (CommitReplicate): apply locally, broadcast the write-set,
        // and ack the client as soon as this returns — but DEFER releasing locks until every replica
        // has applied the write (HandleUnlockAck). Releasing before replication would let a peer-side
        // reader see a stale value. The apply + release are routed through the coordinator so they are
        // serialized with concurrent remote applies and the shared customer last-name index reader.
        _coordinator.CommitReplicate(this);

        Status = TransactionStatus.LocalCompleted;
    }

    public override void Abort()
    {
        Status = TransactionStatus.Aborted;
        // P0-2: AbortRelease uses full-table sweep to catch any lock granted before it
        // was appended to HeldWriteKeys/HeldReadKeys (window between TryGrant returning
        // and the Add call in AcquireReadLock/AcquireWriteLock).
        _coordinator.AbortRelease(this);
        _coordinator.UnregisterTransaction(this);
        throw new TransactionAbortedException($"2PL tx {Tid} aborted.");
    }

    // ──────────────── Lock helpers ────────────────

    private void AcquireReadLock(string key)
    {
        if (Wounded)
            throw new WoundedException($"Tx {Tid} wounded", this);

        // Check if we already hold a lock on this key
        if (HeldWriteKeys.Contains(key) || HeldReadKeys.Contains(key))
            return; // Already holding

        // Acquire local+distributed read lock
        AcquireLockWithRetry(key, LockMode2PL.Read);
        HeldReadKeys.Add(key);
    }

    private void AcquireWriteLock(string key)
    {
        if (Wounded)
            throw new WoundedException($"Tx {Tid} wounded", this);

        // Already holding write lock?
        if (HeldWriteKeys.Contains(key))
            return;

        // Had a read lock? Upgrade: release read tracking, acquire write
        HeldReadKeys.Remove(key); // P2: removed unused `bool hadRead` local

        // Acquire write lock (upgrade or fresh)
        AcquireLockWithRetry(key, LockMode2PL.Write);
        HeldWriteKeys.Add(key);
    }

    /// <summary>
    /// P1-1 (DEFERRED — not refactored): This is a deliberate sync-over-async call.
    /// Known limitation: blocks one ThreadPool thread per in-flight lock wait; can convoy
    /// under very high closed-loop concurrency. Acceptable for the 2PL comparison baseline.
    /// A true fix would require making IExecutionPlan.Execute async throughout.
    /// </summary>
    private void AcquireLockWithRetry(string key, LockMode2PL mode)
    {
        // Backoff cap kept small: inter-node round-trips are ~0.2ms and Wound-Wait guarantees
        // the oldest txn always progresses, so a long cap just leaves freed locks idle while a
        // denied waiter sleeps. A large cap (e.g. 2s) makes a multi-restart txn exceed the
        // benchmark window. See TwoPLQueryHandler for the per-transaction (wound) backoff.
        int delay = 2;
        const int maxDelay = 32;
        while (true)
        {
            if (Wounded)
                throw new WoundedException($"Tx {Tid} wounded while waiting for lock on {key}", this);

            var result = _coordinator.AcquireAsync(this, key, mode).GetAwaiter().GetResult();
            if (result == LockGrantResult.Granted)
                return;

            // Denied — back off and retry
            System.Threading.Thread.Sleep(delay);
            delay = Math.Min(delay * 2, maxDelay);
        }
    }

    // Helper: write via IDictionary so the ListMap struct's internal Lists are mutated correctly.
    private static void Put<TKey, TValue>(IDictionary<TKey, TValue> writeSet, TKey key, TValue value)
        => writeSet[key] = value;

    // ──────────────── YCSB ────────────────

    public override void KeySet(int shard, string key, string value)
    {
        EnsureActive();
        string lockKey = LockKey.KV(shard, key);
        AcquireWriteLock(lockKey);
        Put(WS.KVWriteSet, (shard, key), value);
    }

    public override bool KeyGet(int shard, string key, out string value)
    {
        EnsureActive();
        if (WS.KVWriteSet.TryGetValue((shard, key), out value))
            return true;

        string lockKey = LockKey.KV(shard, key);
        AcquireReadLock(lockKey);

        if (_persistDb.Get(Database.KV, (shard, key), out PersistEntry<string> entry))
        {
            value = entry.Value;
            RS.KVReadKeys.Add((shard, key));
            return true;
        }
        value = default;
        return false;
    }

    // ──────────────── TPC-C Puts ────────────────

    public override void PutWarehouse(Warehouse warehouse)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.Warehouse(warehouse.W_ID));
        Put(WS.WarehouseWriteSet, warehouse.W_ID, warehouse);
    }

    public override void PutDistrict(District district)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.District(district.D_W_ID, district.D_ID));
        Put(WS.DistrictWriteSet, (district.D_W_ID, district.D_ID), district);
    }

    public override void PutCustomer(Customer customer)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.Customer(customer.C_W_ID, customer.C_D_ID, customer.C_ID));
        Put(WS.CustomerWriteSet, (customer.C_W_ID, customer.C_D_ID, customer.C_ID), customer);
    }

    public override void PutItem(Item item)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.Item(item.I_ID));
        Put(WS.ItemWriteSet, item.I_ID, item);
    }

    public override void PutStock(Stock stock)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.Stock(stock.S_W_ID, stock.S_I_ID));
        Put(WS.StockWriteSet, (stock.S_W_ID, stock.S_I_ID), stock);
    }

    public override void PutHistory(History history)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.History(history.H_C_ID, history.H_DATE));
        Put(WS.HistoryWriteSet, (history.H_C_ID, history.H_DATE), history);
    }

    public override void PutNewOrder(NewOrder newOrder)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.NewOrder(newOrder.NO_W_ID, newOrder.NO_D_ID, newOrder.NO_O_ID));
        Put(WS.NewOrderWriteSet, (newOrder.NO_W_ID, newOrder.NO_D_ID, newOrder.NO_O_ID), newOrder);
    }

    public override void PutOrder(Order order)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.Order(order.O_W_ID, order.O_D_ID, order.O_ID));
        Put(WS.OrderWriteSet, (order.O_W_ID, order.O_D_ID, order.O_ID), order);
    }

    public override void PutOrderLine(OrderLine orderLine)
    {
        EnsureActive();
        AcquireWriteLock(LockKey.OrderLine(orderLine.OL_W_ID, orderLine.OL_D_ID, orderLine.OL_O_ID, orderLine.OL_NUMBER));
        Put(WS.OrderLineWriteSet, (orderLine.OL_W_ID, orderLine.OL_D_ID, orderLine.OL_O_ID, orderLine.OL_NUMBER), orderLine);
    }

    // ──────────────── TPC-C Gets ────────────────

    public override bool GetWarehouse(long warehouseId, out Warehouse warehouse)
    {
        EnsureActive();
        if (WS.WarehouseWriteSet.TryGetValue(warehouseId, out warehouse)) return true;
        AcquireReadLock(LockKey.Warehouse(warehouseId));
        if (_persistDb.Get(Database.Warehouse, warehouseId, out PersistEntry<Warehouse> e))
        {
            warehouse = e.Value;
            RS.WarehouseReadKeys.Add(warehouseId);
            return true;
        }
        warehouse = default;
        return false;
    }

    public override bool GetDistrict(long warehouseId, long districtId, out District district)
    {
        EnsureActive();
        var key = (warehouseId, districtId);
        if (WS.DistrictWriteSet.TryGetValue(key, out district)) return true;
        AcquireReadLock(LockKey.District(warehouseId, districtId));
        if (_persistDb.Get(Database.District, key, out PersistEntry<District> e))
        {
            district = e.Value;
            RS.DistrictReadKeys.Add(key);
            return true;
        }
        district = default;
        return false;
    }

    public override bool GetCustomer(long warehouseId, long districtId, long customerId, out Customer customer)
    {
        EnsureActive();
        var key = (warehouseId, districtId, customerId);
        if (WS.CustomerWriteSet.TryGetValue(key, out customer)) return true;
        AcquireReadLock(LockKey.Customer(warehouseId, districtId, customerId));
        if (_persistDb.Get(Database.Customer, key, out PersistEntry<Customer> e))
        {
            customer = e.Value;
            RS.CustomerReadKeys.Add(key);
            return true;
        }
        customer = default;
        return false;
    }

    public override bool GetCustomerByLastName(int warehouseId, int districtId, string lastName, out Customer customer)
    {
        EnsureActive();
        // Scan write set first
        foreach (var kvp in WS.CustomerWriteSet)
        {
            var (cwid, cdid, _) = kvp.Key;
            if (cwid == warehouseId && cdid == districtId && kvp.Value.C_LAST == lastName)
            {
                customer = kvp.Value;
                return true;
            }
        }

        // Lock the index-lookup result; use a coarse table-range lock on lastName
        AcquireReadLock(LockKey.CustomerLastName(warehouseId, districtId, lastName));

        // Scan index. Snapshot the bucket under the coordinator's apply-lock so this read does
        // not race a concurrent index mutation (the index is shared state not protected by the
        // per-key 2PL locks). Per-key Gets run afterwards, outside the lock.
        var ids = _coordinator.SnapshotCustomerIdsByLastName(warehouseId, districtId, lastName);
        if (ids != null)
        {
            var candidates = new List<Customer>();
            foreach (var id in ids)
            {
                if (_persistDb.Get(Database.Customer, id, out PersistEntry<Customer> ce))
                    candidates.Add(ce.Value);
            }
            if (candidates.Count > 0)
            {
                candidates.Sort((a, b) => a.C_ID.CompareTo(b.C_ID));
                int mid = (candidates.Count - 1) / 2;
                customer = candidates[mid];
                RS.CustomerReadKeys.Add((customer.C_W_ID, customer.C_D_ID, customer.C_ID));
                return true;
            }
        }

        // Flat scan fallback
        var scanCustomers = new List<Customer>();
        foreach (var (k, e) in _persistDb.CustomerTableInternal.EnumerateAll())
        {
            var (cwid, cdid, _) = k;
            if (cwid == warehouseId && cdid == districtId && e.Value.C_LAST == lastName)
                scanCustomers.Add(e.Value);
        }
        if (scanCustomers.Count == 0) { customer = null; return false; }
        scanCustomers.Sort((a, b) => a.C_ID.CompareTo(b.C_ID));
        int midIdx = (scanCustomers.Count - 1) / 2;
        customer = scanCustomers[midIdx];
        RS.CustomerReadKeys.Add((customer.C_W_ID, customer.C_D_ID, customer.C_ID));
        return true;
    }

    public override bool GetItem(long itemId, out Item item)
    {
        EnsureActive();
        if (WS.ItemWriteSet.TryGetValue(itemId, out item)) return true;
        AcquireReadLock(LockKey.Item(itemId));
        if (_persistDb.Get(Database.Item, itemId, out PersistEntry<Item> e))
        {
            item = e.Value;
            RS.ItemReadKeys.Add(itemId);
            return true;
        }
        item = default;
        return false;
    }

    public override bool GetStock(long warehouseId, long itemId, out Stock stock)
    {
        EnsureActive();
        var key = (warehouseId, itemId);
        if (WS.StockWriteSet.TryGetValue(key, out stock)) return true;
        AcquireReadLock(LockKey.Stock(warehouseId, itemId));
        if (_persistDb.Get(Database.Stock, key, out PersistEntry<Stock> e))
        {
            stock = e.Value;
            RS.StockReadKeys.Add(key);
            return true;
        }
        stock = default;
        return false;
    }

    public override bool GetHistory(long customerId, long timestamp, out History history)
    {
        EnsureActive();
        var key = (customerId, timestamp);
        if (WS.HistoryWriteSet.TryGetValue(key, out history)) return true;
        AcquireReadLock(LockKey.History(customerId, timestamp));
        if (_persistDb.Get(Database.History, key, out PersistEntry<History> e))
        {
            history = e.Value;
            RS.HistoryReadKeys.Add(key);
            return true;
        }
        history = default;
        return false;
    }

    public override bool GetNewOrder(long warehouseId, long districtId, long orderId, out NewOrder newOrder)
    {
        EnsureActive();
        var key = (warehouseId, districtId, orderId);
        if (WS.NewOrderWriteSet.TryGetValue(key, out newOrder)) return true;
        AcquireReadLock(LockKey.NewOrder(warehouseId, districtId, orderId));
        if (_persistDb.Get(Database.NewOrder, key, out PersistEntry<NewOrder> e))
        {
            newOrder = e.Value;
            RS.NewOrderReadKeys.Add(key);
            return true;
        }
        newOrder = default;
        return false;
    }

    public override bool GetOrder(long warehouseId, long districtId, long orderId, out Order order)
    {
        EnsureActive();
        var key = (warehouseId, districtId, orderId);
        if (WS.OrderWriteSet.TryGetValue(key, out order)) return true;
        AcquireReadLock(LockKey.Order(warehouseId, districtId, orderId));
        if (_persistDb.Get(Database.Order, key, out PersistEntry<Order> e))
        {
            order = e.Value;
            RS.OrderReadKeys.Add(key);
            return true;
        }
        order = default;
        return false;
    }

    public override bool GetOrderLine(long warehouseId, long districtId, long orderId, long orderLineNumber, out OrderLine orderLine)
    {
        EnsureActive();
        var key = (warehouseId, districtId, orderId, orderLineNumber);
        if (WS.OrderLineWriteSet.TryGetValue(key, out orderLine)) return true;
        AcquireReadLock(LockKey.OrderLine(warehouseId, districtId, orderId, orderLineNumber));
        if (_persistDb.Get(Database.OrderLine, key, out PersistEntry<OrderLine> e))
        {
            orderLine = e.Value;
            RS.OrderLineReadKeys.Add(key);
            return true;
        }
        orderLine = default;
        return false;
    }

    private void EnsureActive()
    {
        if (Status != TransactionStatus.Active)
            throw new InvalidOperationException($"2PL tx {Tid}: operation on non-Active transaction (status={Status})");
        if (Wounded)
            throw new WoundedException($"2PL tx {Tid} was wounded", this);
    }
}

/// <summary>
/// Lock key encoding helpers — convert typed DB keys to string lock identifiers.
/// </summary>
internal static class LockKey
{
    public static string KV(int shard, string key) => $"kv:{shard}:{key}";
    public static string Warehouse(long wid) => $"wh:{wid}";
    public static string District(long wid, long did) => $"dist:{wid}:{did}";
    public static string Customer(long wid, long did, long cid) => $"cust:{wid}:{did}:{cid}";
    public static string CustomerLastName(long wid, long did, string lastName) => $"custln:{wid}:{did}:{lastName}";
    public static string Item(long iid) => $"item:{iid}";
    public static string Stock(long wid, long iid) => $"stk:{wid}:{iid}";
    public static string History(long cid, long ts) => $"hist:{cid}:{ts}";
    public static string NewOrder(long wid, long did, long oid) => $"no:{wid}:{did}:{oid}";
    public static string Order(long wid, long did, long oid) => $"ord:{wid}:{did}:{oid}";
    public static string OrderLine(long wid, long did, long oid, long num) => $"ol:{wid}:{did}:{oid}:{num}";
}
