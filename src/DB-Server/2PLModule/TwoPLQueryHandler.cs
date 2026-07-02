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

namespace Minerva.DB_Server.TwoPLModule;

/// <summary>
/// 2PL Query Handler — implements IQueryHandler so it can be used with the shared
/// ProtoClientInterface and Server layers.
///
/// Parses the query, executes through the 2PL transaction path, retries on
/// WoundedException (backoff + re-parse + re-execute).
/// </summary>
public class TwoPLQueryHandler : IQueryHandler
{
    private readonly IQueryParser _queryParser;
    private readonly TwoPLTransactionManager _txManager;
    private readonly PersistentStorage _persistDb;
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public TwoPLQueryHandler(IQueryParser queryParser, TwoPLTransactionManager txManager, PersistentStorage persistDb)
    {
        _queryParser = queryParser;
        _txManager = txManager;
        _persistDb = persistDb;
    }

    public async Task<(bool executed, string result)> ReceivedQuery(ClientRequest query, CancellationToken ct = default)
    {
        if (query.Type == QueryType.Stop || query.Type == QueryType.Stats)
            return (true, ""); // handled by ProtoClientInterface layer

        // Per-transaction wound backoff. Kept small: a wounded txn discards all locks and
        // re-executes from scratch, so with a 2s cap a txn that is wounded a handful of times
        // exceeds the benchmark window and never completes. Wound-Wait guarantees progress
        // (the oldest txn is never wounded), so a short backoff just lets the next-oldest retry
        // promptly once the blocker commits.
        int retryDelay = 2;
        const int maxDelay = 32;

        // P1-3 / starvation fix: pin a stable Wound-Wait priority ONCE per client request so all
        // wound-retries share the same (non-regressing) priority. The PRIMARY key is a wall-clock
        // start timestamp (UtcNow.Ticks): it advances at the same rate on every node, so neither
        // replica is systematically "younger" — the old replica-first ordering perpetually wounded
        // the lower-priority node. The pinned tid is only a tie-breaker. A repeatedly-wounded txn
        // keeps its old timestamp, ages, and is guaranteed to eventually become global-oldest and win.
        int priorityTid = Interlocked.Increment(ref _priorityTidCounter);
        long priorityTimestamp = DateTime.UtcNow.Ticks;
        TwoPLTransactionManager.SetPinnedPriority(priorityTid, priorityTimestamp);
        try
        {
            while (true)
            {
                TwoPLTransaction tx = null;
                try
                {
                    var plan = _queryParser.ParseSQL(query, _txManager);
                    tx = (TwoPLTransaction)plan.Execute();

                    Interlocked.Increment(ref Stats.TotalLocalExecuted);
                    return (true, tx.Result ?? "");
                }
                catch (WoundedException wex)
                {
                    // Abort the wounded txn to release its locks, then back off and retry with the
                    // same PriorityTid. CRITICAL: plan.Execute() throws from deep inside the txn, so
                    // the `tx = plan.Execute()` assignment never ran and the local `tx` is still null
                    // here. We MUST use the transaction carried on the exception — otherwise the
                    // wounded txn is never aborted, its locks leak, and those ghost locks (held by an
                    // "old" abandoned txn that nothing can wound) deadlock the whole cluster.
                    var wounded = wex.Transaction ?? tx;
                    if (wounded != null)
                    {
                        try { SafeAbort(wounded); } catch { /* ignore */ }
                    }
                    await Task.Delay(retryDelay, ct);
                    retryDelay = Math.Min(retryDelay * 2, maxDelay);
                    // Loop again
                }
                catch (TransactionAbortedException ex)
                {
                    return (false, ex.Message);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "2PL query handler unexpected error");
                    throw;
                }
            }
        }
        finally
        {
            TwoPLTransactionManager.ClearPinnedPriority();
        }
    }

    // P1-3: dedicated counter for stable per-request priority tids. Separate from the
    // transaction Tid counter so priorities are independent of identity allocation.
    private int _priorityTidCounter = 0;

    /// <summary>
    /// No-op: 2PL commits synchronously so the client already has its result by the time
    /// this would be called. Required by IQueryHandler interface.
    /// </summary>
    public void NotifyTransactionCommitted(int tid, bool executed = false, string result = null) { }

    /// <summary>
    /// Saves the persistent storage to disk.
    /// </summary>
    public void SaveStorageToDisk()
    {
        _persistDb.SaveStorageToDisk("/mnt/data/minerva_data/");
    }

    private static void SafeAbort(TwoPLTransaction tx)
    {
        if (tx.Status == TransactionStatus.Active)
        {
            try { tx.Abort(); } catch (TransactionAbortedException) { /* expected */ }
        }
    }

    public (long executed, int pending) GetStats()
    {
        return (Stats.TotalLocalExecuted, 0);
    }
}
