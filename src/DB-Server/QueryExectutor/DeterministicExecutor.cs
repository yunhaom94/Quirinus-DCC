using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using DB_Server.QueryExectutor;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.MinervaLog;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.QueryExecutor;

public class DeterministicExecutor(IQueryParser queryParser, PersistentStorage persistedDB, int replicaId, IsolationLevel level)
{
    private readonly IQueryParser _queryParser = queryParser;
    private readonly int ReplicaId = replicaId;
    private readonly IsolationLevel _level = level;
    private DeterministicTxManager _transactionManager;
    private DeterminsticLockManager _lockManager = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();



    public async Task DeterministicExecutionAsync(List<TransactionRecord>[] transactions, int[] replicaPriority, TxCompleteHandler txCompleteHandler, int curEpoch)
    {
        // use insertion sort because transactions are likely mostly sorted
        Sort.SortTransactionsByTID(transactions);

        // RC/RU permit lost updates: re-execution reads the frozen post-valid snapshot and applies
        // writes last-writer-wins (deferApply), instead of the full Calvin read+write locking that
        // SER/SI require.
        bool deferApply = _level == IsolationLevel.RC || _level == IsolationLevel.RU;
        _transactionManager = new(persistedDB, curEpoch, deferApply);

        if (deferApply)
        {
            await LwwExecute(transactions, replicaPriority, txCompleteHandler);
            return;
        }

        int totalTransactions = transactions.Sum(q => q.Count);
        bool sequentialRun = totalTransactions <= 80;

        // run it sequentially if there are very few transactions to avoid the overhead of locking and task scheduling
        if (sequentialRun)
        {
            foreach (var sourceNodeId in replicaPriority)
            {
                foreach (var originalTx in transactions[sourceNodeId])
                {
                    var newTx = _queryParser.ParseSQL(originalTx.Query, _transactionManager).Execute();
                    if (sourceNodeId == ReplicaId)
                    {
                        txCompleteHandler(originalTx.Tid, true, newTx.Result);
                    }
                }
            }

            return;
        }
        else
        {
            foreach (var sourceNodeId in replicaPriority)
            {
                foreach (var originalTx in transactions[sourceNodeId])
                {
                    originalTx.SourceReplicaId = sourceNodeId;
                    _lockManager.Lock(originalTx);
                }
            }

            // Dispatch each transaction as it becomes ready. Every ready transaction releases exactly
            // one permit on ReadySignal (in Lock() initially, and in Release() as locks free up), so we
            // wait for one permit then dequeue one — no busy-spin, and no unsynchronised read of the
            // RtxnWaits dictionary. The deterministic lock order is deadlock-free, so all
            // totalTransactions transactions eventually become ready.
            List<Task> tasks = new(totalTransactions);
            int dispatched = 0;
            while (dispatched < totalTransactions)
            {
                _lockManager.ReadySignal.Wait();
                if (_lockManager.RreadyTxns.TryDequeue(out TransactionRecord tx))
                {
                    tasks.Add(ExecuteSingle(tx, txCompleteHandler));
                    dispatched++;
                }
            }

            await Task.WhenAll([.. tasks]);
        }
    }

    // RC/RU lock-free, two-phase, deterministic re-execution (last-writer-wins).
    //
    // Phase 1 executes every re-executed txn with deferred writes, so nothing flushes to
    // PersistentStorage mid-phase and every txn observes the identical frozen post-valid snapshot
    // (the RC/RU relaxation: no re-executed writer is visible to another re-executed reader).
    // Phase 2 flushes the buffered write-sets in the deterministic order produced below: iterate
    // ReplicaPriority over each source replica's list, which SortTransactionsByTID has ordered by
    // SiloTid. That order is a pure function of replicated state, so it is identical on every replica.
    // Re-execution always runs after the valid-set apply, so re-executed writes win any key collision
    // with the valid set — a convergent last-writer-wins.
    //
    // Run sequentially: parallel phase-1 CreateTransaction would race the manager's id counter and
    // make TPC-C History keys non-deterministic.
    private async Task LwwExecute(List<TransactionRecord>[] transactions, int[] replicaPriority, TxCompleteHandler txCompleteHandler)
    {
        var executed = new List<(TransactionRecord originalTx, DeterministicTx newTx)>();

        // Phase 1: execute reading the frozen snapshot, deferring all writes.
        foreach (var sourceNodeId in replicaPriority)
        {
            foreach (var originalTx in transactions[sourceNodeId])
            {
                var newTx = (DeterministicTx)_queryParser.ParseSQL(originalTx.Query, _transactionManager).Execute();
                executed.Add((originalTx, newTx));
            }
        }

        // Phase 2: apply in deterministic (ReplicaPriority, tid) order, then notify own-replica txns.
        int idx = 0;
        foreach (var sourceNodeId in replicaPriority)
        {
            foreach (var originalTx in transactions[sourceNodeId])
            {
                var newTx = executed[idx++].newTx;
                newTx.FlushDeferred();
                if (sourceNodeId == ReplicaId)
                {
                    txCompleteHandler(originalTx.Tid, true, newTx.Result);
                }
            }
        }

        await Task.CompletedTask;
    }

    public async Task ExecuteSingle(TransactionRecord tx, TxCompleteHandler txCompleteHandler)
    {

        Transaction newTx = null;

        await Task.Run(() =>
        {
            bool executed = false;
            string res = null;
            try
            {
                newTx = _queryParser.ParseSQL(tx.Query, _transactionManager).Execute();
                res = newTx.Result;
                executed = true;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error executing transaction {TransactionId}: {ErrorMessage}", tx.Tid, ex.Message);
                res = ex.ToString();
                executed = false;
                throw; // TODO: for testing
            }
            finally
            {
                _lockManager.Release(tx);
                if (tx.SourceReplicaId == ReplicaId)
                {
                    txCompleteHandler(tx.Tid, executed, res);
                }
            }
        });
    }

}