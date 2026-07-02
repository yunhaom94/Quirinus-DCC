using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using static Minerva.DB_Server.Storage.PersistentStorage;

namespace Minerva.DB_Server.Transactions;

public class TestDirectTx : Transaction
{
    private readonly PersistentStorage _persistDb;
    private readonly int _currCid;

    private readonly WriteSet WriteSet = new();

    public TestDirectTx(int tid, PersistentStorage persistDb, int cid) : base(tid)
    {
        _persistDb = persistDb;
        _currCid = cid;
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

        TxStateHelpers.ApplyWriteSetToPersistentDB(WriteSet, _persistDb, _currCid);
        Status = TransactionStatus.LocalCompleted;
    }

    private static void Put<TKey, TValue>(IDictionary<TKey, TValue> writeSet, TKey key, TValue value)
    {
        writeSet[key] = value;
    }

    private bool Get<TKey, TValue>(IDictionary<TKey, TValue> writeSet, Database database, TKey key, out TValue value)
    {
        if (writeSet.TryGetValue(key, out value))
        {
            return true;
        }
        if (_persistDb.Get<TKey, TValue>(database, key, out PersistEntry<TValue> entry))
        {
            value = entry.Value;
            return true;
        }
        value = default;
        return false;
    }

    // YCSB Ops
    public override void KeySet(int shard, string key, string value)
    {
        Put(WriteSet.KVWriteSet, (shard, key), value);
    }

    public override bool KeyGet(int shard, string key, out string value)
    {
        return Get(WriteSet.KVWriteSet, Database.KV, (shard, key), out value);
    }

    // TPC-C Puts
    public override void PutOrder(Order order)
    {
        Put(WriteSet.OrderWriteSet, (order.O_W_ID, order.O_D_ID, order.O_ID), order);
    }

    public override void PutStock(Stock stock)
    {
        Put(WriteSet.StockWriteSet, (stock.S_W_ID, stock.S_I_ID), stock);
    }

    public override void PutOrderLine(OrderLine orderLine)
    {
        Put(WriteSet.OrderLineWriteSet, (orderLine.OL_W_ID, orderLine.OL_D_ID, orderLine.OL_O_ID, orderLine.OL_NUMBER), orderLine);
    }

    public override void PutCustomer(Customer customer)
    {
        Put(WriteSet.CustomerWriteSet, (customer.C_W_ID, customer.C_D_ID, customer.C_ID), customer);
    }

    public override void PutItem(Item item)
    {
        Put(WriteSet.ItemWriteSet, item.I_ID, item);
    }

    public override void PutWarehouse(Warehouse warehouse)
    {
        Put(WriteSet.WarehouseWriteSet, warehouse.W_ID, warehouse);
    }

    public override void PutDistrict(District district)
    {
        Put(WriteSet.DistrictWriteSet, (district.D_W_ID, district.D_ID), district);
    }

    public override void PutHistory(History history)
    {
        Put(WriteSet.HistoryWriteSet, (history.H_C_ID, history.H_DATE), history);
    }

    public override void PutNewOrder(NewOrder newOrder)
    {
        Put(WriteSet.NewOrderWriteSet, (newOrder.NO_W_ID, newOrder.NO_D_ID, newOrder.NO_O_ID), newOrder);
    }

    // TPC-C Gets
    public override bool GetWarehouse(long warehouseId, out Warehouse warehouse)
    {
        return Get(WriteSet.WarehouseWriteSet, Database.Warehouse, warehouseId, out warehouse);
    }

    public override bool GetDistrict(long warehouseId, long districtId, out District district)
    {
        return Get(WriteSet.DistrictWriteSet, Database.District, (warehouseId, districtId), out district);
    }

    public override bool GetCustomer(long warehouseId, long districtId, long customerId, out Customer customer)
    {
        return GetCustomerByID((warehouseId, districtId, customerId), out customer);
    }

    private bool GetCustomerByID((long, long, long) customerId, out Customer customer)
    {
        return Get(WriteSet.CustomerWriteSet, Database.Customer, customerId, out customer);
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
            var cl = customerList.ToList();
            cl.Sort((a, b) => a.CID.CompareTo(b.CID));

            int middleIndex = cl.Count / 2;
            if (cl.Count % 2 == 0)
            {
                middleIndex--;
            }
            GetCustomerByID(cl[middleIndex], out customer);
            return true;
        }
    }

    public override bool GetItem(long itemId, out Item item)
    {
        return Get(WriteSet.ItemWriteSet, Database.Item, itemId, out item);
    }

    public override bool GetStock(long warehouseId, long itemId, out Stock stock)
    {
        return Get(WriteSet.StockWriteSet, Database.Stock, (warehouseId, itemId), out stock);
    }

    public override bool GetHistory(long customerId, long timestamp, out History history)
    {
        return Get(WriteSet.HistoryWriteSet, Database.History, (customerId, timestamp), out history);
    }

    public override bool GetNewOrder(long warehouseId, long districtId, long orderId, out NewOrder newOrder)
    {
        return Get(WriteSet.NewOrderWriteSet, Database.NewOrder, (warehouseId, districtId, orderId), out newOrder);
    }

    public override bool GetOrder(long warehouseId, long districtId, long orderId, out Order order)
    {
        return Get(WriteSet.OrderWriteSet, Database.Order, (warehouseId, districtId, orderId), out order);
    }

    public override bool GetOrderLine(long warehouseId, long districtId, long orderId, long orderLineNumber, out OrderLine orderLine)
    {
        return Get(WriteSet.OrderLineWriteSet, Database.OrderLine, (warehouseId, districtId, orderId, orderLineNumber), out orderLine);
    }
}

public class TestDirectManager : ITransactionManager
{
    private readonly PersistentStorage _persistedDb;
    private int _nextTransactionId;
    private readonly int _currCid;

    public TestDirectManager(PersistentStorage persistedDb, int currCid = 0)
    {
        _persistedDb = persistedDb;
        _nextTransactionId = 1;
        _currCid = currCid;
    }

    public Transaction CreateTransaction()
    {
        int tid = Interlocked.Increment(ref _nextTransactionId);
        return new TestDirectTx(tid, _persistedDb, _currCid);
    }
}
