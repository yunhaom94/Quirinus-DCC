using System;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.Benchmarks;

// Atomic read-modify-write increment of a single YCSB counter key (KVCmds[0]).
// Reads the integer value, increments by 1, writes it back — one transaction.
// Re-executable by DeterministicExecutor (it re-parses this same query), so under
// SER/SI a conflicting increment re-reads the committed value and still adds 1.
public class BasicRmwTx(ClientRequest query, ITransactionManager transactionManager) : ExecutionPlan(query, transactionManager)
{
    public override Transaction Execute()
    {
        var tx = _transactionManager.CreateTransaction();
        tx.Begin();

        var cmd = _query.KVCmds[0];
        int current = 0;
        if (tx.KeyGet(cmd.Shard, cmd.Key, out var value) && !string.IsNullOrEmpty(value))
            int.TryParse(value, out current);

        tx.KeySet(cmd.Shard, cmd.Key, (current + 1).ToString());
        tx.Complete();
        tx.Result = (current + 1).ToString();
        return tx;
    }
}
