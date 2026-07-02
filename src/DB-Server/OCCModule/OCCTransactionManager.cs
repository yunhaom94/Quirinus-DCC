using System.Threading;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.OCCModule;

/// <summary>
/// Creates OCCTransaction instances, allocating monotonically increasing Tid values.
/// The commit version is assigned by the OCCCoordinator at commit time (globally unique,
/// replica-encoded) — no per-request pinning needed here.
/// </summary>
public class OCCTransactionManager : ITransactionManager
{
    private int _tidCounter = 0;
    private readonly int _coordinatorReplicaId;
    private readonly PersistentStorage _persistDb;
    private readonly OCCCoordinator _coordinator;

    public OCCTransactionManager(
        int coordinatorReplicaId,
        PersistentStorage persistDb,
        OCCCoordinator coordinator)
    {
        _coordinatorReplicaId = coordinatorReplicaId;
        _persistDb = persistDb;
        _coordinator = coordinator;
    }

    /// <summary>
    /// No-op stubs retained for test call sites that previously used the pinned-timestamp API.
    /// OCC commit versions are assigned by OCCCoordinator (globally unique, replica-encoded);
    /// per-request pinning is neither needed nor correct here.
    /// </summary>
    public static void SetPinnedCommitTimestamp(long ticks) { }
    public static void ClearPinnedCommitTimestamp() { }

    public Transaction CreateTransaction()
    {
        int tid = Interlocked.Increment(ref _tidCounter);
        return new OCCTransaction(tid, _coordinatorReplicaId, _persistDb, _coordinator);
    }
}
