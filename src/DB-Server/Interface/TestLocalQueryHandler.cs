using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.Interface;

public class TestLocalQueryHandler : IQueryHandler
{
    private readonly PersistentStorage _persistentStorage;
    private readonly TestSerialExecutor _serialExecutor;
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public TestLocalQueryHandler(TestSerialExecutor serialExecutor, PersistentStorage pdb)
    {
        _serialExecutor = serialExecutor;
        _persistentStorage = pdb;
    }

    public Task<(bool executed, string result)> ReceivedQuery(ClientRequest query, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        try
        {
            var tx = _serialExecutor.ExecuteSingle(query);

            if (tx is null)
            {
                return Task.FromResult((false, (string)null));
            }

            if (tx.Status == TransactionStatus.LocalCompleted)
            {
                Interlocked.Increment(ref Stats.TotalLocalExecuted);
                return Task.FromResult((true, tx.Result));
            }

            _logger.LogWarning("Transaction {TransactionId} did not complete locally, status: {Status}", tx.Tid, tx.Status);
            return Task.FromResult((false, tx.Result));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error executing query: {Query}, {ex}", query, ex.Message);
            return Task.FromResult((false, ex.ToString()));
        }
    }

    public void NotifyTransactionCommitted(int tid, bool executed = false, string result = null)
    {
        // No-op: ReceivedQuery returns synchronously after local execution, so there is no pending waiter to notify.
    }

    public void SaveStorageToDisk()
    {
        _persistentStorage.SaveStorageToDisk("/mnt/data/minerva_data/");
        _logger.LogInformation("Storage saved to disk.");
    }
}
