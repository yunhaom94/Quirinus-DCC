using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.OCCModule;

/// <summary>
/// OCC Query Handler — implements IQueryHandler so it can be used with the shared
/// ProtoClientInterface and Server layers.
///
/// Parses the query, executes through the OCC transaction path, retries on
/// OCCValidationException (backoff + re-parse + re-execute). Commit versions are assigned
/// by OCCCoordinator at commit time (globally unique, replica-encoded) — no per-request
/// pinning is needed here.
/// </summary>
public class OCCQueryHandler : IQueryHandler
{
    private readonly IQueryParser _queryParser;
    private readonly OCCTransactionManager _txManager;
    private readonly PersistentStorage _persistDb;
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public OCCQueryHandler(IQueryParser queryParser, OCCTransactionManager txManager, PersistentStorage persistDb)
    {
        _queryParser = queryParser;
        _txManager = txManager;
        _persistDb = persistDb;
    }

    public async Task<(bool executed, string result)> ReceivedQuery(ClientRequest query, CancellationToken ct = default)
    {
        if (query.Type == QueryType.Stop || query.Type == QueryType.Stats)
            return (true, ""); // handled by ProtoClientInterface layer

        // Per-request OCC retry backoff. Kept small: OCC conflicts resolve by retry+re-execute,
        // and short backoff reduces latency when contention clears quickly.
        int retryDelay = 2;
        const int maxDelay = 32;

        while (true)
        {
            OCCTransaction tx = null;
            try
            {
                var plan = _queryParser.ParseSQL(query, _txManager);
                tx = (OCCTransaction)plan.Execute();

                Interlocked.Increment(ref Stats.TotalLocalExecuted);
                return (true, tx.Result ?? "");
            }
            catch (OCCValidationException vex)
            {
                // plan.Execute() may throw before the `tx =` assignment runs —
                // use the exception's Transaction reference (same pattern as WoundedException).
                var abortTx = vex.Transaction ?? tx;
                if (abortTx != null && abortTx.Status == TransactionStatus.Active)
                {
                    try { abortTx.Abort(); } catch (TransactionAbortedException) { /* expected */ }
                }
                await Task.Delay(retryDelay, ct);
                retryDelay = Math.Min(retryDelay * 2, maxDelay);
                // Loop: re-parse and re-execute.
            }
            catch (TransactionAbortedException ex)
            {
                return (false, ex.Message);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "OCC query handler unexpected error");
                throw;
            }
        }
    }

    /// <summary>
    /// No-op: OCC commits synchronously so the client already has its result.
    /// Required by IQueryHandler interface.
    /// </summary>
    public void NotifyTransactionCommitted(int tid, bool executed = false, string result = null) { }

    /// <summary>
    /// Saves the persistent storage to disk.
    /// </summary>
    public void SaveStorageToDisk()
    {
        _persistDb.SaveStorageToDisk("/mnt/data/minerva_data/");
    }

    public (long executed, int pending) GetStats()
    {
        return (Stats.TotalLocalExecuted, 0);
    }
}
