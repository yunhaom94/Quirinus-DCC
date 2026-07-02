using System.Threading;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.TwoPLModule;

/// <summary>
/// Creates TwoPLTransaction instances, allocating monotonically increasing Tid values.
///
/// P1-3: Supports a pinned priority tid so that wound-retries of the same client request
/// share a stable (non-increasing) priority. The query handler sets _pinnedPriorityTid on
/// the executing thread once per request; CreateTransaction() consumes it if set.
/// The sync-over-async execution path (IExecutionPlan.Execute) runs on one thread per
/// request, so ThreadLocal is safe here.
/// </summary>
public class TwoPLTransactionManager : ITransactionManager
{
    private int _tidCounter = 0;
    private readonly int _coordinatorReplicaId;
    private readonly PersistentStorage _persistDb;
    private readonly TwoPLLockCoordinator _coordinator;

    // P1-3 / starvation fix: thread-local pinned priority. Query handler sets these before the
    // retry loop and clears them after. CreateTransaction() uses them when set, otherwise
    // defaults (PriorityTid -> Tid, PriorityTimestamp -> now).
    [System.ThreadStatic]
    private static int? _pinnedPriorityTid;
    [System.ThreadStatic]
    private static long? _pinnedPriorityTimestamp;

    public TwoPLTransactionManager(
        int coordinatorReplicaId,
        int[] replicaPriority,
        PersistentStorage persistDb,
        TwoPLLockCoordinator coordinator)
    {
        _coordinatorReplicaId = coordinatorReplicaId;
        _persistDb = persistDb;
        _coordinator = coordinator;
    }

    /// <summary>
    /// Pin a stable Wound-Wait priority — a start timestamp (the PRIMARY key) plus a tie-break
    /// tid — for all CreateTransaction() calls on this thread until ClearPinnedPriority() is
    /// called. Used by TwoPLQueryHandler once per client request so every wound-retry shares the
    /// same (non-regressing) priority and the txn ages toward becoming the global-oldest.
    /// </summary>
    public static void SetPinnedPriority(int priorityTid, long startTimestampTicks)
    {
        _pinnedPriorityTid = priorityTid;
        _pinnedPriorityTimestamp = startTimestampTicks;
    }

    /// <summary>
    /// Clear the pinned priority after a request completes (success or permanent abort).
    /// </summary>
    public static void ClearPinnedPriority()
    {
        _pinnedPriorityTid = null;
        _pinnedPriorityTimestamp = null;
    }

    public Transaction CreateTransaction()
    {
        int tid = Interlocked.Increment(ref _tidCounter);
        int priorityTid = _pinnedPriorityTid ?? tid;  // P1-3: use pinned if available
        long priorityTimestamp = _pinnedPriorityTimestamp ?? System.DateTime.UtcNow.Ticks;
        var tx = new TwoPLTransaction(
            tid,
            _coordinatorReplicaId,
            _persistDb,
            _coordinator);
        tx.PriorityTid = priorityTid;
        tx.PriorityTimestamp = priorityTimestamp;
        return tx;
    }
}
