using System.Collections.Generic;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.OCCModule;

/// <summary>
/// OCC transaction.
///
/// Read/write phase is FULLY LOCAL and non-blocking — no lock waiting during execution.
/// Each Get* checks the local write set first (read-your-writes), then PersistentStorage,
/// recording (OCCKey, validator.CurrentVersion(key)) into ReadVersions.
/// Each Put*/KeySet buffers into WS and records the OCCKey in WriteKeys.
///
/// Complete(): coordinator.ValidateAndCommit() → throws OCCValidationException on abort.
/// Abort(): coordinator releases reservations (if any) and unregisters.
/// </summary>
public class OCCTransaction : Transactions.Transaction
{
    public readonly WriteSet WS = new();
    public readonly ReadSet RS = new();

    // Backward-validation read set: key → version at read time.
    public readonly List<OCCReadVersion> ReadVersions = new();
    // Keys this txn intends to write (for reservation).
    public readonly List<string> WriteKeys = new();

    public readonly int CoordinatorReplicaId;
    private readonly PersistentStorage _persistDb;
    private readonly OCCCoordinator _coordinator;

    // Set to true by ValidateAndCommit right before broadcasting ValidateRequest.
    // AbortRelease uses this to skip Abort broadcasts when the global phase never started
    // (the common OCC abort path: local validation failed, no peers were contacted).
    public bool GlobalPhaseStarted;

    public OCCTransaction(int tid, int coordinatorReplicaId, PersistentStorage persistDb, OCCCoordinator coordinator)
        : base(tid)
    {
        CoordinatorReplicaId = coordinatorReplicaId;
        _persistDb = persistDb;
        _coordinator = coordinator;
    }

    public override void Begin()
    {
        Status = TransactionStatus.Active;
        _coordinator.RegisterTransaction(this);
    }

    public override void Complete()
    {
        if (Status != TransactionStatus.Active)
            throw new System.InvalidOperationException($"OCC tx {Tid}: Complete called in non-Active state {Status}");

        // ValidateAndCommit runs local validation+reserve, then (if multi-node) global validate,
        // then applies + notifies. Throws OCCValidationException on conflict.
        _coordinator.ValidateAndCommit(this);

        Status = TransactionStatus.LocalCompleted;
    }

    public override void Abort()
    {
        Status = TransactionStatus.Aborted;
        // Release any reservations that were set (validate may have reserved write keys).
        _coordinator.AbortRelease(this);
        _coordinator.UnregisterTransaction(this);
        throw new TransactionAbortedException($"OCC tx {Tid} aborted.");
    }

    // ──────────────── Read helpers ────────────────

    /// <summary>
    /// Stamp a read: record (key, currentVersion) for backward validation at commit.
    /// </summary>
    private void StampRead(string occKey)
    {
        // Don't double-stamp reads (read-your-writes: WS is checked first, so this won't
        // be called for keys in WS). Also skip if already in ReadVersions for this key.
        for (int i = 0; i < ReadVersions.Count; i++)
        {
            if (ReadVersions[i].Key == occKey) return;
        }
        long version = _coordinator.CurrentVersion(occKey);
        ReadVersions.Add(new OCCReadVersion { Key = occKey, Version = version });
    }

    /// <summary>
    /// Record a write key (dedup). The version will be bumped at commit.
    /// </summary>
    private void RecordWrite(string occKey)
    {
        if (!WriteKeys.Contains(occKey))
            WriteKeys.Add(occKey);
    }

    // Helper: write via IDictionary so the ListMap struct's internal Lists are mutated correctly.
    private static void Put<TKey, TValue>(IDictionary<TKey, TValue> writeSet, TKey key, TValue value)
        => writeSet[key] = value;

    private void EnsureActive()
    {
        if (Status != TransactionStatus.Active)
            throw new System.InvalidOperationException($"OCC tx {Tid}: operation on non-Active transaction (status={Status})");
    }

    // ──────────────── YCSB ────────────────

    public override void KeySet(int shard, string key, string value)
    {
        EnsureActive();
        string occKey = OCCKey.KV(shard, key);
        Put(WS.KVWriteSet, (shard, key), value);
        RecordWrite(occKey);
    }

    public override bool KeyGet(int shard, string key, out string value)
    {
        EnsureActive();
        // Read-your-writes: check local WS first.
        if (WS.KVWriteSet.TryGetValue((shard, key), out value))
            return true;

        string occKey = OCCKey.KV(shard, key);
        StampRead(occKey);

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
        Put(WS.WarehouseWriteSet, warehouse.W_ID, warehouse);
        RecordWrite(OCCKey.Warehouse(warehouse.W_ID));
    }

    public override void PutDistrict(District district)
    {
        EnsureActive();
        Put(WS.DistrictWriteSet, (district.D_W_ID, district.D_ID), district);
        RecordWrite(OCCKey.District(district.D_W_ID, district.D_ID));
    }

    public override void PutCustomer(Customer customer)
    {
        EnsureActive();
        Put(WS.CustomerWriteSet, (customer.C_W_ID, customer.C_D_ID, customer.C_ID), customer);
        RecordWrite(OCCKey.Customer(customer.C_W_ID, customer.C_D_ID, customer.C_ID));
    }

    public override void PutItem(Item item)
    {
        EnsureActive();
        Put(WS.ItemWriteSet, item.I_ID, item);
        RecordWrite(OCCKey.Item(item.I_ID));
    }

    public override void PutStock(Stock stock)
    {
        EnsureActive();
        Put(WS.StockWriteSet, (stock.S_W_ID, stock.S_I_ID), stock);
        RecordWrite(OCCKey.Stock(stock.S_W_ID, stock.S_I_ID));
    }

    public override void PutHistory(History history)
    {
        EnsureActive();
        Put(WS.HistoryWriteSet, (history.H_C_ID, history.H_DATE), history);
        RecordWrite(OCCKey.History(history.H_C_ID, history.H_DATE));
    }

    public override void PutNewOrder(NewOrder newOrder)
    {
        EnsureActive();
        Put(WS.NewOrderWriteSet, (newOrder.NO_W_ID, newOrder.NO_D_ID, newOrder.NO_O_ID), newOrder);
        RecordWrite(OCCKey.NewOrder(newOrder.NO_W_ID, newOrder.NO_D_ID, newOrder.NO_O_ID));
    }

    public override void PutOrder(Order order)
    {
        EnsureActive();
        Put(WS.OrderWriteSet, (order.O_W_ID, order.O_D_ID, order.O_ID), order);
        RecordWrite(OCCKey.Order(order.O_W_ID, order.O_D_ID, order.O_ID));
    }

    public override void PutOrderLine(OrderLine orderLine)
    {
        EnsureActive();
        Put(WS.OrderLineWriteSet, (orderLine.OL_W_ID, orderLine.OL_D_ID, orderLine.OL_O_ID, orderLine.OL_NUMBER), orderLine);
        RecordWrite(OCCKey.OrderLine(orderLine.OL_W_ID, orderLine.OL_D_ID, orderLine.OL_O_ID, orderLine.OL_NUMBER));
    }

    // ──────────────── TPC-C Gets ────────────────

    public override bool GetWarehouse(long warehouseId, out Warehouse warehouse)
    {
        EnsureActive();
        if (WS.WarehouseWriteSet.TryGetValue(warehouseId, out warehouse)) return true;
        StampRead(OCCKey.Warehouse(warehouseId));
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
        StampRead(OCCKey.District(warehouseId, districtId));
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
        StampRead(OCCKey.Customer(warehouseId, districtId, customerId));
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
        // Scan WS first.
        foreach (var kvp in WS.CustomerWriteSet)
        {
            var (cwid, cdid, _) = kvp.Key;
            if (cwid == warehouseId && cdid == districtId && kvp.Value.C_LAST == lastName)
            {
                customer = kvp.Value;
                return true;
            }
        }

        // Use the index (snapshot under _applyLock to avoid race with concurrent apply).
        StampRead(OCCKey.CustomerLastName(warehouseId, districtId, lastName));
        var ids = _coordinator.SnapshotCustomerIdsByLastName(warehouseId, districtId, lastName);
        if (ids != null)
        {
            var candidates = new System.Collections.Generic.List<Customer>();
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

        // Flat scan fallback.
        var scanCustomers = new System.Collections.Generic.List<Customer>();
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
        StampRead(OCCKey.Item(itemId));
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
        StampRead(OCCKey.Stock(warehouseId, itemId));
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
        StampRead(OCCKey.History(customerId, timestamp));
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
        StampRead(OCCKey.NewOrder(warehouseId, districtId, orderId));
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
        StampRead(OCCKey.Order(warehouseId, districtId, orderId));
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
        StampRead(OCCKey.OrderLine(warehouseId, districtId, orderId, orderLineNumber));
        if (_persistDb.Get(Database.OrderLine, key, out PersistEntry<OrderLine> e))
        {
            orderLine = e.Value;
            RS.OrderLineReadKeys.Add(key);
            return true;
        }
        orderLine = default;
        return false;
    }
}

/// <summary>
/// OCC key encoding helpers — mirror TwoPLModule.LockKey verbatim.
/// Convert typed DB keys to string version-map identifiers.
/// </summary>
internal static class OCCKey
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
