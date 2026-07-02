using System;
using Minerva.DB_Server.Benchmarks;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// CRDT Payment: every monetary aggregate (W_YTD, D_YTD, C_BALANCE, C_YTD_PAYMENT, C_PAYMENT_CNT)
// becomes a commutative counter op. The only row write is the History insert (unique key per Tid), so
// the transaction is conflict-free and fast-path eligible. Rows are still read (for identity / names).
public class CRDTPayment(ClientRequest query, ITransactionManager transactionManager) : ExecutionPlan(query, transactionManager)
{
    public override Transaction Execute()
    {
        var tx = _transactionManager.CreateTransaction();
        tx.Begin();
        if (tx is ICRDTTx c) c.CrdtFastPathEligible = true;

        var req = _query.Tpccp;
        int warehouseId = req.WID;
        int districtId = req.DID;
        int customerId = req.CID;
        string customerLastName = req.CLAST;
        double amount = req.AMOUNT;

        tx.GetWarehouse(warehouseId, out var warehouse);
        tx.GetDistrict(warehouseId, districtId, out var district);

        (tx as ICRDTTx)?.AddCounter(Storage.Database.Warehouse, CounterField.W_YTD, amount, warehouseId);
        (tx as ICRDTTx)?.AddCounter(Storage.Database.District, CounterField.D_YTD, amount, warehouseId, districtId);

        Customer customer;
        if (customerId != -1)
            tx.GetCustomer(warehouseId, districtId, customerId, out customer);
        else
            tx.GetCustomerByLastName(warehouseId, districtId, customerLastName, out customer);

        if (customer == null)
            throw new Exception("Customer not found");

        (tx as ICRDTTx)?.AddCounter(Storage.Database.Customer, CounterField.C_BALANCE, -amount, customer.C_W_ID, customer.C_D_ID, customer.C_ID);
        (tx as ICRDTTx)?.AddCounter(Storage.Database.Customer, CounterField.C_YTD_PAYMENT, amount, customer.C_W_ID, customer.C_D_ID, customer.C_ID);
        (tx as ICRDTTx)?.AddCounter(Storage.Database.Customer, CounterField.C_PAYMENT_CNT, 1, customer.C_W_ID, customer.C_D_ID, customer.C_ID);

        var history = new History
        {
            H_C_ID = customer.C_ID,
            H_C_D_ID = districtId,
            H_C_W_ID = warehouseId,
            H_D_ID = districtId,
            H_W_ID = warehouseId,
            H_DATE = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
            H_AMOUNT = amount,
            H_DATA = $"{warehouse.W_NAME}    {district.D_NAME}"
        };
        tx.PutHistory(history);

        tx.Complete();
        return tx;
    }
}
