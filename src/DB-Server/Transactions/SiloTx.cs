using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.Transactions;

public class SiloTx : Transaction
{
    private const long LOCK_BIT = 0x4;    // bit 2
    private const long LATEST_BIT = 0x2;  // bit 1

    public IsolationLevel Level = IsolationLevel.SER;
    private bool SnapshotReads =>
        Level == IsolationLevel.SI || Level == IsolationLevel.RC ||
        (Level == IsolationLevel.SER && _manager.SerReordering);

    public WriteSet WS = new();
    public ReadSet RS = new();
    public KeyAccessedFromSnapshotStore keyAccessedFromSnapshot = new();
    public bool ReadFromSnapshot;
    private readonly ReadsTimeStamp _reads = new();

    public HashSet<int> PrevTx { get; init; } = [];

    // high 32 bits = epoch
    // low 29 bits = local transaction id
    // bit 2 = lock
    // bit 1 = latest version
    // bit 0 = absent (not used here)
    public long SiloTid;

    private readonly PersistentStorage _persistDb;
    private readonly ITempStorage _tempState;
    private readonly MinervaSiloTxManager _manager;

    public SiloTx(int tid, PersistentStorage persistDb, ITempStorage tempState, MinervaSiloTxManager manager) : base(tid)
    {
        _persistDb = persistDb;
        _tempState = tempState;
        _manager = manager;
    }

    public override void Abort()
    {
        Status = TransactionStatus.Aborted;
        throw new TransactionAbortedException($"Transaction {Tid} aborted by user request.");
    }

    public override void Begin()
    {
        Status = TransactionStatus.Active;
    }

    public override void Complete()
    {
        if (Status != TransactionStatus.Active)
        {
            throw new InvalidOperationException($"Transaction {Tid} is not active. Cannot complete.");
        }

        // SER reordering: reads came from the immutable snapshot; only WW can invalidate.
        if (Level == IsolationLevel.SER && _manager.SerReordering)
        {
            // Acquire write locks first, then detect WW under the locks (avoids a TOCTOU race where
            // a concurrent same-key writer's locked-but-unwritten placeholder is invisible to the check).
            LockRecords(_tempState.KV, WS.KVWriteSet);
            LockRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
            LockRecords(_tempState.District, WS.DistrictWriteSet);
            LockRecords(_tempState.Customer, WS.CustomerWriteSet);
            LockRecords(_tempState.Item, WS.ItemWriteSet);
            LockRecords(_tempState.Stock, WS.StockWriteSet);
            LockRecords(_tempState.History, WS.HistoryWriteSet);
            LockRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
            LockRecords(_tempState.Order, WS.OrderWriteSet);
            LockRecords(_tempState.OrderLine, WS.OrderLineWriteSet);

            if (HasWwConflict())
            {
                UnlockAllWriteSetRecords();
                Status = TransactionStatus.DidNotExecute;
                return;
            }

            SiloTid = _manager.GenerateCommitTid(ComputeMaxReadWriteTid());
            WriteRecords(_tempState.KV, WS.KVWriteSet);
            WriteRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
            WriteRecords(_tempState.District, WS.DistrictWriteSet);
            WriteRecords(_tempState.Customer, WS.CustomerWriteSet);
            WriteRecords(_tempState.Item, WS.ItemWriteSet);
            WriteRecords(_tempState.Stock, WS.StockWriteSet);
            WriteRecords(_tempState.History, WS.HistoryWriteSet);
            WriteRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
            WriteRecords(_tempState.Order, WS.OrderWriteSet);
            WriteRecords(_tempState.OrderLine, WS.OrderLineWriteSet);
            _reads.ReadsTimeStampToReadSet(RS);
            ReadFromSnapshot = true;
            Status = TransactionStatus.LocalCompleted;
            return;
        }

        if (Level == IsolationLevel.SI || Level == IsolationLevel.RC)
        {
            // Snapshot reads are always valid; no locks, no TempStorage writes, no retry.
            _reads.ReadsTimeStampToReadSet(RS);
            MaybeMarkReadOnly();
            Status = TransactionStatus.LocalCompleted;
            return;
        }

        if (Level == IsolationLevel.RU)
        {
            // Dirty reads accepted (no read validation); still publish writes to TempStorage so other
            // RU txns can observe them; never fails/retries.
            LockRecords(_tempState.KV, WS.KVWriteSet);
            LockRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
            LockRecords(_tempState.District, WS.DistrictWriteSet);
            LockRecords(_tempState.Customer, WS.CustomerWriteSet);
            LockRecords(_tempState.Item, WS.ItemWriteSet);
            LockRecords(_tempState.Stock, WS.StockWriteSet);
            LockRecords(_tempState.History, WS.HistoryWriteSet);
            LockRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
            LockRecords(_tempState.Order, WS.OrderWriteSet);
            LockRecords(_tempState.OrderLine, WS.OrderLineWriteSet);
            SiloTid = _manager.GenerateCommitTid(ComputeMaxReadWriteTid());
            WriteRecords(_tempState.KV, WS.KVWriteSet);
            WriteRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
            WriteRecords(_tempState.District, WS.DistrictWriteSet);
            WriteRecords(_tempState.Customer, WS.CustomerWriteSet);
            WriteRecords(_tempState.Item, WS.ItemWriteSet);
            WriteRecords(_tempState.Stock, WS.StockWriteSet);
            WriteRecords(_tempState.History, WS.HistoryWriteSet);
            WriteRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
            WriteRecords(_tempState.Order, WS.OrderWriteSet);
            WriteRecords(_tempState.OrderLine, WS.OrderLineWriteSet);
            _reads.ReadsTimeStampToReadSet(RS);
            MaybeMarkReadOnly();
            Status = TransactionStatus.LocalCompleted;
            return;
        }

        // SER: existing full Silo OCC path below, unchanged.
        // Phase 1: Lock all write-set records
        LockRecords(_tempState.KV, WS.KVWriteSet);
        LockRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
        LockRecords(_tempState.District, WS.DistrictWriteSet);
        LockRecords(_tempState.Customer, WS.CustomerWriteSet);
        LockRecords(_tempState.Item, WS.ItemWriteSet);
        LockRecords(_tempState.Stock, WS.StockWriteSet);
        LockRecords(_tempState.History, WS.HistoryWriteSet);
        LockRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
        LockRecords(_tempState.Order, WS.OrderWriteSet);
        LockRecords(_tempState.OrderLine, WS.OrderLineWriteSet);

        // Phase 2: Validate read set
        if (!ValidateRecords(_tempState.KV, _reads.YCSBReadsTimeStamp, WS.KVWriteSet) ||
            !ValidateRecords(_tempState.Warehouse, _reads.WarehouseReadsTimeStamp, WS.WarehouseWriteSet) ||
            !ValidateRecords(_tempState.District, _reads.DistrictReadsTimeStamp, WS.DistrictWriteSet) ||
            !ValidateRecords(_tempState.Customer, _reads.CustomerReadsTimeStamp, WS.CustomerWriteSet) ||
            !ValidateRecords(_tempState.Item, _reads.ItemReadsTimeStamp, WS.ItemWriteSet) ||
            !ValidateRecords(_tempState.Stock, _reads.StockReadsTimeStamp, WS.StockWriteSet) ||
            !ValidateRecords(_tempState.History, _reads.HistoryReadsTimeStamp, WS.HistoryWriteSet) ||
            !ValidateRecords(_tempState.NewOrder, _reads.NewOrderReadsTimeStamp, WS.NewOrderWriteSet) ||
            !ValidateRecords(_tempState.Order, _reads.OrderReadsTimeStamp, WS.OrderWriteSet) ||
            !ValidateRecords(_tempState.OrderLine, _reads.OrderLineReadsTimeStamp, WS.OrderLineWriteSet))
        {
            UnlockAllWriteSetRecords();
            Status = TransactionStatus.Failed;
            throw new TransactionFailedException($"Transaction {Tid} aborted due to Silo validation failure");
        }

        // Generate TID after validation passes (Silo paper §4.2):
        // smallest TID larger than all read/written TIDs, worker's last TID, in current epoch
        SiloTid = _manager.GenerateCommitTid(ComputeMaxReadWriteTid());

        // Phase 3: Write new versions and release locks
        WriteRecords(_tempState.KV, WS.KVWriteSet);
        WriteRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
        WriteRecords(_tempState.District, WS.DistrictWriteSet);
        WriteRecords(_tempState.Customer, WS.CustomerWriteSet);
        WriteRecords(_tempState.Item, WS.ItemWriteSet);
        WriteRecords(_tempState.Stock, WS.StockWriteSet);
        WriteRecords(_tempState.History, WS.HistoryWriteSet);
        WriteRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
        WriteRecords(_tempState.Order, WS.OrderWriteSet);
        WriteRecords(_tempState.OrderLine, WS.OrderLineWriteSet);

        // Populate the read set from recorded timestamps
        _reads.ReadsTimeStampToReadSet(RS);

        MaybeMarkReadOnly();
        Status = TransactionStatus.LocalCompleted;
    }

    // Aria-style WW check: a write-set key already holds an IsValid temp entry written by a
    // DIFFERENT txn this epoch => write-write conflict. Read-only against temp (no mutation).
    private bool HasWwConflict()
    {
        return Ww(_tempState.KV, WS.KVWriteSet) || Ww(_tempState.Warehouse, WS.WarehouseWriteSet) ||
               Ww(_tempState.District, WS.DistrictWriteSet) || Ww(_tempState.Customer, WS.CustomerWriteSet) ||
               Ww(_tempState.Item, WS.ItemWriteSet) || Ww(_tempState.Stock, WS.StockWriteSet) ||
               Ww(_tempState.History, WS.HistoryWriteSet) || Ww(_tempState.NewOrder, WS.NewOrderWriteSet) ||
               Ww(_tempState.Order, WS.OrderWriteSet) || Ww(_tempState.OrderLine, WS.OrderLineWriteSet);
    }

    private bool Ww<TKey, TValue>(ITempTable<TKey, TValue> t, IDictionary<TKey, TValue> writeSet)
    {
        // Called while THIS txn holds the write locks but has not yet written. Any write-set key whose
        // temp entry is already IsValid was written by a DIFFERENT txn this epoch => WW conflict.
        foreach (var key in writeSet.Keys)
            if (t.Get(key, out var e) && e.IsValid)
                return true;
        return false;
    }

    // ReadOnlyAutoDetect: empty write set => result is snapshot-derived; mark for fast-path eligibility.
    private void MaybeMarkReadOnly()
    {
        if (_manager.ReadOnlyAutoDetect && WS.IsEmpty)
            ReadFromSnapshot = true;
    }

    private void UnlockAllWriteSetRecords()
    {
        UnlockRecords(_tempState.KV, WS.KVWriteSet);
        UnlockRecords(_tempState.Warehouse, WS.WarehouseWriteSet);
        UnlockRecords(_tempState.District, WS.DistrictWriteSet);
        UnlockRecords(_tempState.Customer, WS.CustomerWriteSet);
        UnlockRecords(_tempState.Item, WS.ItemWriteSet);
        UnlockRecords(_tempState.Stock, WS.StockWriteSet);
        UnlockRecords(_tempState.History, WS.HistoryWriteSet);
        UnlockRecords(_tempState.NewOrder, WS.NewOrderWriteSet);
        UnlockRecords(_tempState.Order, WS.OrderWriteSet);
        UnlockRecords(_tempState.OrderLine, WS.OrderLineWriteSet);
    }

    // Silo phase 1
    private void LockRecords<TKey, TValue>(ITempTable<TKey, TValue> tempTable, IDictionary<TKey, TValue> writeSet)
    {
        // 1. Sort keys to prevent deadlocks
        var sortedKeys = new List<TKey>(writeSet.Keys);
        sortedKeys.Sort(Comparer<TKey>.Default);

        // 2-3. Acquire lock bit in sorted order, spinning until acquired
        foreach (var key in sortedKeys)
        {
            if (!tempTable.Get(key, out var entry))
            {
                // New record: use double-checked lock so exactly one thread inserts
                // the locked placeholder. Without this, two threads can both observe
                // the key missing, both Put, and both believe they hold the lock.
                lock (tempTable)
                {
                    if (!tempTable.Get(key, out entry))
                    {
                        entry = new TempEntry<TValue>(writeSet[key], 0, Tid) { SiloTid = LOCK_BIT | LATEST_BIT, IsValid = false };
                        tempTable.Put(key, entry);
                        continue; // We inserted under the lock — lock bit is already set
                    }
                    // Another thread inserted while we waited; fall through to spin-CAS below
                }
            }

            // Spin-CAS to acquire the lock bit on the existing (or race-winner's) entry.
            // SpinWait escalates to Thread.Yield/Sleep after a few spins so waiters on a hot key
            // don't monopolize the few cores needed by the commit/re-execution threads.
            var spinner = new SpinWait();
            while (true)
            {
                long current = Interlocked.Read(ref entry.SiloTid);
                if ((current & LOCK_BIT) != 0)
                {
                    // Lock held by another txn
                    spinner.SpinOnce();
                    continue;
                }
                if (Interlocked.CompareExchange(ref entry.SiloTid, current | LOCK_BIT, current) == current)
                    break;
            }
        }
    }

    // Silo phase 2: validate read set for one table
    // Abort if any read record's TID changed, is no longer latest, or is locked by another txn
    private bool ValidateRecords<TKey, TValue>(
        ITempTable<TKey, TValue> tempTable,
        IDictionary<TKey, long> readTids,
        IDictionary<TKey, TValue> writeSet)
    {
        foreach (var (key, readTid) in readTids)
        {
            // Key was read from persistent storage
            if (!tempTable.Get(key, out var entry) && readTid == 0)
            {
                continue;
            }
            
            long current = Interlocked.Read(ref entry.SiloTid);

            // Check 1: TID changed since we read it (mask out status bits for comparison)
            if ((current & ~(LOCK_BIT | LATEST_BIT)) != readTid)
            {
                return false;
            }

            // Check 2: record is no longer the latest version
            if ((current & LATEST_BIT) == 0)
            {
                return false;
            }

            // Check 3: record is locked by a different transaction (not in our write set)
            if ((current & LOCK_BIT) != 0 && !writeSet.ContainsKey(key))
            {
                return false;
            }
        }

        return true;
    }

    // Silo phase 3: write new versions and release locks for one table
    private void WriteRecords<TKey, TValue>(
        ITempTable<TKey, TValue> tempTable,
        IDictionary<TKey, TValue> writeSet)
    {
        foreach (var (key, value) in writeSet)
        {
            tempTable.Get(key, out var entry);

            // Update the record value and mark as valid
            entry.Value = value;
            entry.IsValid = true;

            // Memory fence: ensure the new value is visible before we expose the new TID
            Thread.MemoryBarrier();

            // Write new TID with lock bit cleared and latest bit set (atomic release)
            Interlocked.Exchange(ref entry.SiloTid, SiloTid | LATEST_BIT);
        }
    }

    // Release locks on abort: clear the lock bit for all write-set records
    private void UnlockRecords<TKey, TValue>(
        ITempTable<TKey, TValue> tempTable,
        IDictionary<TKey, TValue> writeSet)
    {
        foreach (var key in writeSet.Keys)
        {
            if (!tempTable.Get(key, out var entry))
                continue;

            while (true)
            {
                long current = Interlocked.Read(ref entry.SiloTid);
                long unlocked = current & ~LOCK_BIT;
                if (Interlocked.CompareExchange(ref entry.SiloTid, unlocked, current) == current)
                    break;
            }
        }
    }




    /// <summary>
    /// Find the maximum SiloTid across all read and write set entries (stripping status bits).
    /// Used for Silo TID generation requirement (a): TID must be larger than any read/written TID.
    /// </summary>
    private long ComputeMaxReadWriteTid()
    {
        long max = 0;

        // Scan read set TIDs
        MaxFromReads(ref max, _reads.YCSBReadsTimeStamp);
        MaxFromReads(ref max, _reads.WarehouseReadsTimeStamp);
        MaxFromReads(ref max, _reads.DistrictReadsTimeStamp);
        MaxFromReads(ref max, _reads.CustomerReadsTimeStamp);
        MaxFromReads(ref max, _reads.ItemReadsTimeStamp);
        MaxFromReads(ref max, _reads.StockReadsTimeStamp);
        MaxFromReads(ref max, _reads.HistoryReadsTimeStamp);
        MaxFromReads(ref max, _reads.NewOrderReadsTimeStamp);
        MaxFromReads(ref max, _reads.OrderReadsTimeStamp);
        MaxFromReads(ref max, _reads.OrderLineReadsTimeStamp);

        // Scan write set entries' current TIDs in temp storage
        MaxFromWrites(ref max, _tempState.KV, WS.KVWriteSet);
        MaxFromWrites(ref max, _tempState.Warehouse, WS.WarehouseWriteSet);
        MaxFromWrites(ref max, _tempState.District, WS.DistrictWriteSet);
        MaxFromWrites(ref max, _tempState.Customer, WS.CustomerWriteSet);
        MaxFromWrites(ref max, _tempState.Item, WS.ItemWriteSet);
        MaxFromWrites(ref max, _tempState.Stock, WS.StockWriteSet);
        MaxFromWrites(ref max, _tempState.History, WS.HistoryWriteSet);
        MaxFromWrites(ref max, _tempState.NewOrder, WS.NewOrderWriteSet);
        MaxFromWrites(ref max, _tempState.Order, WS.OrderWriteSet);
        MaxFromWrites(ref max, _tempState.OrderLine, WS.OrderLineWriteSet);

        return max;
    }

    private static void MaxFromReads<TKey>(ref long max, IDictionary<TKey, long> readTids)
    {
        foreach (var tid in readTids.Values)
        {
            if (tid > max) max = tid;
        }
    }

    private static void MaxFromWrites<TKey, TValue>(ref long max, ITempTable<TKey, TValue> tempTable, IDictionary<TKey, TValue> writeSet)
    {
        foreach (var key in writeSet.Keys)
        {
            if (tempTable.Get(key, out var entry))
            {
                // Strip status bits (lock, latest, absent)
                long tid = Interlocked.Read(ref entry.SiloTid) & ~(LOCK_BIT | LATEST_BIT);
                if (tid > max) max = tid;
            }
        }
    }

    private void Put<TKey, TValue>(IDictionary<TKey, TValue> writeSet, TKey key, TValue value)
    {
        if (Status != TransactionStatus.Active)
        {
            throw new InvalidOperationException($"Transaction {Tid} is not active. Cannot set value for key '{key}'.");
        }

        writeSet[key] = value;
    }

    private bool Get<TKey, TValue>(TKey key,
        out TValue value,
        IDictionary<TKey, TValue> writeSet,
        Database database,
        ITempTable<TKey, TValue> tempTable,
        IDictionary<TKey, long> readTid,
        IDictionary<TKey, int> snapshotTracker)
    {
        if (Status != TransactionStatus.Active)
        {
            throw new InvalidOperationException($"Transaction {Tid} is not active. Cannot get value for key '{key}'.");
        }

        // Check write set first
        if (writeSet.TryGetValue(key, out value))
        {
            return true;
        }

        // Check temp storage with Silo read protocol (paper §4.5):
        // Read TID before and after the value snapshot. If a writer modified the entry
        // between the two reads (v1 != v2), the (value, tid) pair is inconsistent — retry.
        // SI and RC skip TempStorage entirely — they read only the committed snapshot.
        if (!SnapshotReads && tempTable.Get(key, out var entry) && entry.IsValid)
        {
            var spinner = new SpinWait();
            while (true)
            {
                long v1 = Interlocked.Read(ref entry.SiloTid);
                if ((v1 & LOCK_BIT) != 0)
                {
                    spinner.SpinOnce();
                    continue;
                }

                // Snapshot value while lock appears clear
                value = entry.Value;

                // Re-read TID: if it changed, a writer raced us — discard and retry
                long v2 = Interlocked.Read(ref entry.SiloTid);
                if (v1 != v2)
                {
                    spinner.SpinOnce();
                    continue;
                }

                // TID stable across value read: record consistent (value, tid) pair
                readTid[key] = v1 & ~(LOCK_BIT | LATEST_BIT);
                PrevTx.Add(entry.Tid);
                break;
            }
            return true;
        }

        // Fall through to persistent storage
        if (_persistDb.Get(database, key, out PersistEntry<TValue> p))
        {
            value = p.Value;
            // Not in temp storage, so record 0 (no SiloTid to validate)
            readTid[key] = 0;
            snapshotTracker[key] = p.Cid;
            return true;
        }

        value = default;
        return false;
    }

    // YCSB Ops
    public override void KeySet(int shard, string key, string value)
    {
        Put(WS.KVWriteSet, (shard, key), value);
    }

    public override bool KeyGet(int shard, string key, out string value)
    {
        return Get((shard, key), out value,
            WS.KVWriteSet,
            Database.KV,
            _tempState.KV,
            _reads.YCSBReadsTimeStamp,
            keyAccessedFromSnapshot.KVKeyAccessedFromSnapshot);
    }

    // TPC-C Puts
    public override void PutOrder(Order order)
    {
        Put(WS.OrderWriteSet, (order.O_W_ID, order.O_D_ID, order.O_ID), order);
    }

    public override void PutStock(Stock stock)
    {
        Put(WS.StockWriteSet, (stock.S_W_ID, stock.S_I_ID), stock);
    }

    public override void PutOrderLine(OrderLine orderLine)
    {
        Put(WS.OrderLineWriteSet, (orderLine.OL_W_ID, orderLine.OL_D_ID, orderLine.OL_O_ID, orderLine.OL_NUMBER), orderLine);
    }

    public override void PutCustomer(Customer customer)
    {
        Put(WS.CustomerWriteSet, (customer.C_W_ID, customer.C_D_ID, customer.C_ID), customer);
    }

    public override void PutItem(Item item)
    {
        Put(WS.ItemWriteSet, item.I_ID, item);
    }

    public override void PutWarehouse(Warehouse warehouse)
    {
        Put(WS.WarehouseWriteSet, warehouse.W_ID, warehouse);
    }

    public override void PutDistrict(District district)
    {
        Put(WS.DistrictWriteSet, (district.D_W_ID, district.D_ID), district);
    }

    public override void PutHistory(History history)
    {
        Put(WS.HistoryWriteSet, history.MakeKey(Tid), history);
    }

    public override void PutNewOrder(NewOrder newOrder)
    {
        Put(WS.NewOrderWriteSet, (newOrder.NO_W_ID, newOrder.NO_D_ID, newOrder.NO_O_ID), newOrder);
    }

    // TPC-C Gets
    public override bool GetWarehouse(long warehouseId, out Warehouse warehouse)
    {
        return Get(warehouseId, out warehouse,
            WS.WarehouseWriteSet,
            Database.Warehouse,
            _tempState.Warehouse,
            _reads.WarehouseReadsTimeStamp,
            keyAccessedFromSnapshot.WarehouseReadsFromSnapshot);
    }

    public override bool GetDistrict(long warehouseId, long districtId, out District district)
    {
        return Get((warehouseId, districtId), out district,
            WS.DistrictWriteSet,
            Database.District,
            _tempState.District,
            _reads.DistrictReadsTimeStamp,
            keyAccessedFromSnapshot.DistrictReadsFromSnapshot);
    }

    public override bool GetCustomer(long warehouseId, long districtId, long customerId, out Customer customer)
    {
        return GetCustomerByID((warehouseId, districtId, customerId), out customer);
    }

    private bool GetCustomerByID((long, long, long) customerIdStr, out Customer customer)
    {
        return Get(customerIdStr, out customer,
            WS.CustomerWriteSet,
            Database.Customer,
            _tempState.Customer,
            _reads.CustomerReadsTimeStamp,
            keyAccessedFromSnapshot.CustomerReadsFromSnapshot);
    }

    public override bool GetCustomerByLastName(int warehouseId, int districtId, string lastName, out Customer customer)
    {
        var customerKey = (warehouseId, districtId, lastName);

        if (!_persistDb.CustomerIndexByLastName.TryGetValue(customerKey, out var customerList) || customerList.Count == 0)
        {
            customer = null;
            return false;
        }

        if (customerList.Count == 1)
        {
            GetCustomerByID(customerList.Last(), out customer);
            return true;
        }
        else
        {
            List<Customer> customers = [];
            foreach (var id in customerList)
            {
                if (GetCustomerByID(id, out var cust))
                {
                    customers.Add(cust);
                }
            }

            customers.Sort((c1, c2) => c1.C_ID.CompareTo(c2.C_ID));
            int middleIndex = customers.Count / 2;
            if (customers.Count % 2 == 0)
            {
                middleIndex--;
            }
            customer = customers[middleIndex];
            return true;
        }
    }

    public override bool GetItem(long itemId, out Item item)
    {
        return Get(itemId, out item,
            WS.ItemWriteSet,
            Database.Item,
            _tempState.Item,
            _reads.ItemReadsTimeStamp,
            keyAccessedFromSnapshot.ItemReadsFromSnapshot);
    }

    public override bool GetStock(long warehouseId, long itemId, out Stock stock)
    {
        return Get((warehouseId, itemId), out stock,
            WS.StockWriteSet,
            Database.Stock,
            _tempState.Stock,
            _reads.StockReadsTimeStamp,
            keyAccessedFromSnapshot.StockReadsFromSnapshot);
    }

    public override bool GetHistory(long customerId, long timestamp, out History history)
    {
        return Get((customerId, timestamp), out history,
            WS.HistoryWriteSet,
            Database.History,
            _tempState.History,
            _reads.HistoryReadsTimeStamp,
            keyAccessedFromSnapshot.HistoryReadsFromSnapshot);
    }

    public override bool GetNewOrder(long warehouseId, long districtId, long orderId, out NewOrder newOrder)
    {
        return Get((warehouseId, districtId, orderId), out newOrder,
            WS.NewOrderWriteSet,
            Database.NewOrder,
            _tempState.NewOrder,
            _reads.NewOrderReadsTimeStamp,
            keyAccessedFromSnapshot.NewOrderReadsFromSnapshot);
    }

    public override bool GetOrder(long warehouseId, long districtId, long orderId, out Order order)
    {
        return Get((warehouseId, districtId, orderId), out order,
            WS.OrderWriteSet,
            Database.Order,
            _tempState.Order,
            _reads.OrderReadsTimeStamp,
            keyAccessedFromSnapshot.OrderReadsFromSnapshot);
    }

    public override bool GetOrderLine(long warehouseId, long districtId, long orderId, long orderLineNumber, out OrderLine orderLine)
    {
        return Get((warehouseId, districtId, orderId, orderLineNumber), out orderLine,
            WS.OrderLineWriteSet,
            Database.OrderLine,
            _tempState.OrderLine,
            _reads.OrderLineReadsTimeStamp,
            keyAccessedFromSnapshot.OrderLineReadsFromSnapshot);
    }
}