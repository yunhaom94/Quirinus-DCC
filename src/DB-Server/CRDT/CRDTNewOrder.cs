using System;
using System.Collections.Generic;
using System.Linq;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// Coordination-free New-Order. Every field New-Order touched on a row write is now either a
// commutative counter op (S_YTD, S_ORDER_CNT, S_REMOTE_CNT, S_QUANTITY, D_NEXT_O_ID) or a unique
// insert (Order/NewOrder/OrderLine), and the order id comes from a per-replica disjoint allocator. The
// district and stock rows are never written, so New-Order generates no conflict edges and is fast-path
// eligible. S_QUANTITY is read as baseline + committed delta (a last-committed-epoch snapshot); the
// restock decision is made once here and baked into the op's delta, so every replica converges.
public class CRDTNewOrder(ClientRequest query, ITransactionManager transactionManager,
    OrderIdAllocator allocator, CRDTCounterStore counterStore) : ExecutionPlan(query, transactionManager)
{
    private readonly OrderIdAllocator _allocator = allocator;
    private readonly CRDTCounterStore _counterStore = counterStore;

    public override Transaction Execute()
    {
        var tx = _transactionManager.CreateTransaction();
        tx.Begin();
        if (tx is ICRDTTx c) c.CrdtFastPathEligible = true; // fully I-confluent: no conflicting writes

        var req = _query.Tpccno;
        int warehouseId = req.W_ID;
        int districtId = req.D_ID;
        int customerId = req.C_ID;
        var items = req.Items.Select(i => (itemId: i.I_ID, supplyWarehouseId: i.W_ID, quantity: i.Q)).ToList();

        tx.GetWarehouse(warehouseId, out var warehouse);
        tx.GetDistrict(warehouseId, districtId, out var district);
        tx.GetCustomer(warehouseId, districtId, customerId, out var customer);

        // Order id from the per-replica disjoint allocator (no district row write). D_NEXT_O_ID is kept
        // as a +1 commutative counter so the field still reflects orders issued.
        long nextOrderId = _allocator.Next(warehouseId, districtId);
        (tx as ICRDTTx)?.AddCounter(Storage.Database.District, CounterField.D_NEXT_O_ID, 1, warehouseId, districtId);

        bool allLocal = items.All(item => item.supplyWarehouseId == warehouseId);

        tx.PutOrder(new Order
        {
            O_ID = nextOrderId, O_D_ID = districtId, O_W_ID = warehouseId, O_C_ID = customerId,
            O_ENTRY_D = DateTimeOffset.UtcNow.ToUnixTimeSeconds(), O_OL_CNT = items.Count, O_ALL_LOCAL = allLocal
        });

        tx.PutNewOrder(new NewOrder { NO_O_ID = nextOrderId, NO_D_ID = districtId, NO_W_ID = warehouseId });

        double totalAmount = 0;
        for (int i = 0; i < items.Count; i++)
        {
            var (itemId, supplyWarehouseId, quantity) = items[i];

            if (!tx.GetItem(itemId, out var item))
                tx.Abort();

            tx.GetStock(supplyWarehouseId, itemId, out var stock);

            // S_QUANTITY is now a readable commutative counter. Read the current value as
            // baseline (row) + committed delta (store), decide the restock locally, and emit the delta.
            double currentQuantity = stock.S_QUANTITY
                + _counterStore.GetDelta(Storage.Database.Stock, CounterField.S_QUANTITY, supplyWarehouseId, itemId);
            double quantityDelta = (currentQuantity - quantity < 10) ? (-quantity + 91) : (-quantity);

            (tx as ICRDTTx)?.AddCounter(Storage.Database.Stock, CounterField.S_QUANTITY, quantityDelta, supplyWarehouseId, itemId);
            (tx as ICRDTTx)?.AddCounter(Storage.Database.Stock, CounterField.S_YTD, quantity, supplyWarehouseId, itemId);
            (tx as ICRDTTx)?.AddCounter(Storage.Database.Stock, CounterField.S_ORDER_CNT, 1, supplyWarehouseId, itemId);
            (tx as ICRDTTx)?.AddCounter(Storage.Database.Stock, CounterField.S_REMOTE_CNT, supplyWarehouseId != warehouseId ? 1 : 0, supplyWarehouseId, itemId);

            // No PutStock: the stock row is never written, so it generates no conflict edge.

            double itemAmount = item.I_PRICE * quantity;
            totalAmount += itemAmount;

            tx.PutOrderLine(new OrderLine
            {
                OL_O_ID = nextOrderId, OL_D_ID = districtId, OL_W_ID = warehouseId, OL_NUMBER = i + 1,
                OL_I_ID = itemId, OL_SUPPLY_W_ID = supplyWarehouseId, OL_QUANTITY = quantity,
                OL_AMOUNT = itemAmount, OL_DELIVERY_D = 0, OL_DIST_INFO = "OL Info"
            });
        }

        _ = totalAmount * (1 + warehouse.W_TAX + district.D_TAX) * (1 - customer.C_DISCOUNT);

        tx.Complete();
        return tx;
    }
}
