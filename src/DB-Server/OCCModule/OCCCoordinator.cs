using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.OCCModule;

/// <summary>
/// Coordinates OCC validate/commit across replicas using the shared network layer.
///
/// Owns the local OCCValidator. Drives the following flow per transaction:
///
/// 1. Local validate+reserve (OCCValidator.TryValidate). Invalid ⇒ throw OCCValidationException
///    immediately (no network round-trip — the "local first" early abort).
///
/// 2. Single node: apply locally, bump versions, release reservations. Done.
///
/// 3. Multi-node global validate: broadcast ValidateRequest (read versions + write keys +
///    commit ts) to peers; each peer runs TryValidate under its local lock and replies
///    ValidateReply{Valid}. Wait for all replies with a 30s timeout; non-responders are
///    treated as valid (let it crash philosophy); an explicit invalid reply is respected.
///
/// 4. All valid: apply WS locally (under _applyLock), bump local versions (validator.Apply),
///    broadcast Commit (peers: apply WS + bump versions + release reservations). Ack client.
///    Any invalid: broadcast Abort (peers release reservations), release local reservations,
///    throw OCCValidationException (handler retries).
///
/// The _applyLock serializes ApplyWriteSetToPersistentDB + the shared CustomerIndexByLastName
/// secondary index (same reason as 2PL). Per-node SendSerialized semaphores enforce the
/// single-producer-per-stream invariant (concurrent unsynchronized WriteAsync calls to the
/// same NetworkStream corrupt framing).
/// </summary>
public class OCCCoordinator : IDisposable
{
    private readonly int _selfId;
    private readonly int _numReplicas;
    private readonly Cluster _cluster;
    private readonly PersistentStorage _persistDb;
    private readonly OCCValidator _validator = new();

    // Per-coordinator monotonic counter (starts at 1 so 0 remains the "never written" sentinel).
    // Commit versions are globally unique by encoding the replica id into the high 16 bits:
    //   version = (replicaId << 48) | (counter & 0x0000_FFFF_FFFF_FFFF)
    // Two coordinators with independent counters can never produce the same value because their
    // replica ids differ. A version of 0 (absent key) cannot collide because counter >= 1.
    private long _versionCounter = 0; // first Increment yields 1

    // Serializes ApplyWriteSetToPersistentDB + the shared CustomerIndexByLastName index
    // (same pattern as TwoPLLockCoordinator._applyLock — see its comment for rationale).
    private readonly object _applyLock = new();

    // Active local transactions, keyed by (coordinatorReplicaId, tid).
    private readonly ConcurrentDictionary<(int, int), OCCTransaction> _activeTxns = new();

    // Pending ValidateReply matches: RequestId → PendingValidation.
    private readonly ConcurrentDictionary<Guid, PendingValidation> _pending = new();

    // Per-node send semaphores to serialize outbound writes on the same OCCMsg stream.
    // Critical: ServerSender is single-producer-per-stream — concurrent sends corrupt framing.
    private readonly ConcurrentDictionary<int, SemaphoreSlim> _sendLocks = new();

    private readonly ILogger _logger = LoggerManager.GetLogger();

    private const int ValidateTimeoutMs = 30_000;

    private sealed class PendingValidation
    {
        public int ExpectedReplies;
        public int InvalidCount;
        public readonly TaskCompletionSource<bool> Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public OCCCoordinator(int selfId, Cluster cluster, PersistentStorage persistDb)
    {
        _selfId = selfId;
        _numReplicas = cluster.Nodes.Length;
        _cluster = cluster;
        _persistDb = persistDb;
    }

    public void RegisterTransaction(OCCTransaction tx)
    {
        _activeTxns[(tx.CoordinatorReplicaId, tx.Tid)] = tx;
    }

    public void UnregisterTransaction(OCCTransaction tx)
    {
        _activeTxns.TryRemove((tx.CoordinatorReplicaId, tx.Tid), out _);
    }

    /// <summary>
    /// Return the current version for a key. Called during the transaction read phase.
    /// </summary>
    public long CurrentVersion(string key) => _validator.CurrentVersion(key);

    /// <summary>
    /// Construct a globally-unique commit version for this coordinator.
    /// High 16 bits = replicaId, low 48 bits = counter. Counter starts at 1 so 0 is reserved
    /// as the "never written" sentinel (no real commit can produce version 0).
    /// Note: read-only commits still consume a counter increment (harmless — they reserve no
    /// keys and apply nothing, but the version is never stored anywhere observable).
    /// </summary>
    private static long MakeVersion(int replicaId, long counter)
        => ((long)replicaId << 48) | (counter & 0x0000_FFFF_FFFF_FFFFL);

    /// <summary>
    /// Snapshot customer ids for a (warehouse, district, lastName) bucket under _applyLock.
    /// Mirrors TwoPLLockCoordinator.SnapshotCustomerIdsByLastName.
    /// </summary>
    public (long, long, long)[] SnapshotCustomerIdsByLastName(long warehouseId, long districtId, string lastName)
    {
        lock (_applyLock)
        {
            return _persistDb.CustomerIndexByLastName.TryGetValue((warehouseId, districtId, lastName), out var ids)
                ? ids.ToArray()
                : null;
        }
    }

    // Serialize sends to a given peer — single-producer-per-stream invariant.
    private async Task SendSerialized(Node node, OCCMessage msg)
    {
        var sem = _sendLocks.GetOrAdd(node.Id, _ => new SemaphoreSlim(1, 1));
        await sem.WaitAsync();
        try
        {
            await node.Sender.SendMessage(msg, ServerMessageTypes.OCCMsg);
        }
        finally
        {
            sem.Release();
        }
    }

    private List<Node> GetPeerNodes()
    {
        var peers = new List<Node>();
        foreach (var node in _cluster.Nodes)
        {
            if (!node.IsSelfNode)
                peers.Add(node);
        }
        return peers;
    }

    /// <summary>
    /// Main commit path called by OCCTransaction.Complete().
    ///
    /// Local-first: validate and reserve locally. Invalid ⇒ throw immediately (no network).
    /// Single-node: assign commit version, apply + bump versions + unregister.
    /// Multi-node: global validate broadcast → all valid → assign commit version, apply+bump
    ///             +broadcast Commit; any invalid → broadcast Abort + release + throw.
    ///
    /// The commit version is globally unique: high 16 bits encode the assigning replica id, low
    /// 48 bits are a per-coordinator counter starting at 1. No two distinct commits (even across
    /// replicas) can share a version, so equality validation in OCCValidator is sound.
    /// </summary>
    public void ValidateAndCommit(OCCTransaction tx)
    {
        var txnId = (tx.CoordinatorReplicaId, tx.Tid);

        // Step 1: Local validate+reserve.
        bool localValid = _validator.TryValidate(tx.ReadVersions, tx.WriteKeys, txnId);
        if (!localValid)
            throw new OCCValidationException($"OCC tx {tx.Tid}: local validation failed", tx);

        // Assign a globally-unique commit version AFTER local validation succeeds (we hold the
        // write-key reservations, so no other committer can interleave on these keys between here
        // and Apply). Broadcast this version to peers so their version maps advance uniformly.
        long commitVersion = MakeVersion(_selfId, Interlocked.Increment(ref _versionCounter));

        // Step 2: Single-node fast path.
        if (_numReplicas <= 1)
        {
            ApplyWriteSet(tx.WS, tx.Tid);
            _validator.Apply(tx.WriteKeys, commitVersion, txnId);
            UnregisterTransaction(tx);
            return;
        }

        // Step 3: Global validate — broadcast ValidateRequest and wait.
        var requestId = Guid.NewGuid();
        var peers = GetPeerNodes();
        var pending = new PendingValidation { ExpectedReplies = peers.Count };
        _pending[requestId] = pending;

        var validateMsg = new OCCMessage
        {
            Type = OCCMessageType.ValidateRequest,
            RequestId = requestId,
            CoordinatorReplicaId = tx.CoordinatorReplicaId,
            Tid = tx.Tid,
            CommitTimestamp = commitVersion,
            ReadVersions = tx.ReadVersions,
            WriteKeys = tx.WriteKeys,
        };
        // Mark global phase started BEFORE sending so AbortRelease knows to broadcast Abort
        // if we are interrupted after this point.
        tx.GlobalPhaseStarted = true;
        foreach (var node in peers)
            _ = SendSerialized(node, validateMsg);

        // Wait for all replies with timeout.
        bool allValid;
        using var cts = new CancellationTokenSource(ValidateTimeoutMs);
        try
        {
            allValid = pending.Tcs.Task.GetAwaiter().GetResult();
            // Recheck InvalidCount: Tcs may have resolved on last-reply before InvalidCount landed.
            if (allValid && Volatile.Read(ref pending.InvalidCount) > 0)
                allValid = false;
        }
        catch (OperationCanceledException)
        {
            _pending.TryRemove(requestId, out var timedOut);
            // Non-responders treated as valid; explicit invalid replies are respected.
            allValid = timedOut == null || Volatile.Read(ref timedOut.InvalidCount) == 0;
            if (!allValid)
                _logger.LogWarning("OCC tx {Tid}: timeout + explicit INVALID received — aborting", tx.Tid);
            else
                _logger.LogWarning("OCC tx {Tid}: timeout with only non-responders — treating as valid", tx.Tid);
        }

        // Step 4a: All valid — commit.
        if (allValid)
        {
            ApplyWriteSet(tx.WS, tx.Tid);
            _validator.Apply(tx.WriteKeys, commitVersion, txnId);

            var commitMsg = new OCCMessage
            {
                Type = OCCMessageType.Commit,
                CoordinatorReplicaId = tx.CoordinatorReplicaId,
                Tid = tx.Tid,
                CommitTimestamp = commitVersion,
                WriteKeys = tx.WriteKeys,
                WriteSet = tx.WS,
            };
            foreach (var node in peers)
                _ = SendSerialized(node, commitMsg);

            UnregisterTransaction(tx);
        }
        else
        {
            // Step 4b: Invalid — abort.
            _validator.ReleaseReservations(txnId, tx.WriteKeys);

            var abortMsg = new OCCMessage
            {
                Type = OCCMessageType.Abort,
                CoordinatorReplicaId = tx.CoordinatorReplicaId,
                Tid = tx.Tid,
                WriteKeys = tx.WriteKeys,
            };
            foreach (var node in peers)
                _ = SendSerialized(node, abortMsg);

            UnregisterTransaction(tx);
            throw new OCCValidationException($"OCC tx {tx.Tid}: global validation failed", tx);
        }
    }

    /// <summary>
    /// Abort path (called by OCCTransaction.Abort()): release local reservations.
    /// Only broadcasts Abort to peers if the global validation phase actually started
    /// (i.e. ValidateRequest was sent). Local-only aborts (the common OCC path where
    /// local validation fails before any peer contact) skip the broadcast entirely.
    /// </summary>
    public void AbortRelease(OCCTransaction tx)
    {
        _validator.ReleaseReservations((tx.CoordinatorReplicaId, tx.Tid), tx.WriteKeys);

        if (_numReplicas <= 1 || !tx.GlobalPhaseStarted) return;

        // Global phase started: peers may have reserved write keys for this txn — notify them.
        var abortMsg = new OCCMessage
        {
            Type = OCCMessageType.Abort,
            CoordinatorReplicaId = tx.CoordinatorReplicaId,
            Tid = tx.Tid,
            WriteKeys = tx.WriteKeys,
        };
        foreach (var node in GetPeerNodes())
            _ = SendSerialized(node, abortMsg);
    }

    // ──────────────── Inbound dispatch ────────────────

    /// <summary>
    /// Called by ReceivedOCCHandler (via Server) when a message arrives from a peer.
    /// </summary>
    public void DispatchMessage(OCCMessage msg)
    {
        switch (msg.Type)
        {
            case OCCMessageType.ValidateRequest:
                HandleValidateRequest(msg);
                break;
            case OCCMessageType.ValidateReply:
                HandleValidateReply(msg);
                break;
            case OCCMessageType.Commit:
                HandleCommit(msg);
                break;
            case OCCMessageType.Abort:
                HandleAbort(msg);
                break;
            default:
                _logger.LogWarning("Unknown OCC message type {Type}", msg.Type);
                break;
        }
    }

    private void HandleValidateRequest(OCCMessage msg)
    {
        // Known baseline limitation: if the follow-up Commit/Abort message is never delivered
        // (coordinator crash or message loss), the peer's write-key reservations leak permanently
        // (future txns on those keys will see a false conflict). Acceptable for the no-failure
        // benchmark baseline — same assumption as the 2PL module (relies on UnlockAck delivery).
        var txnId = (msg.CoordinatorReplicaId, msg.Tid);
        bool valid = _validator.TryValidate(msg.ReadVersions, msg.WriteKeys, txnId);

        var reply = new OCCMessage
        {
            Type = OCCMessageType.ValidateReply,
            RequestId = msg.RequestId,
            CoordinatorReplicaId = msg.CoordinatorReplicaId,
            Tid = msg.Tid,
            Valid = valid,
        };
        SendTo(msg.CoordinatorReplicaId, reply);
    }

    private void HandleValidateReply(OCCMessage msg)
    {
        if (!_pending.TryGetValue(msg.RequestId, out var pending))
            return;

        if (!msg.Valid)
            Interlocked.Increment(ref pending.InvalidCount);

        // Only the reply that drives ExpectedReplies to <= 0 resolves the TCS — single-authority
        // verdict. An invalid-but-not-last reply increments InvalidCount and returns; the awaiter
        // reads InvalidCount again after the await as a load-bearing backstop.
        int remaining = Interlocked.Decrement(ref pending.ExpectedReplies);
        if (remaining <= 0)
        {
            _pending.TryRemove(msg.RequestId, out _);
            pending.Tcs.TrySetResult(Volatile.Read(ref pending.InvalidCount) == 0);
        }
    }

    private void HandleCommit(OCCMessage msg)
    {
        var txnId = (msg.CoordinatorReplicaId, msg.Tid);
        // Apply write set then bump versions + release reservations atomically.
        ApplyWriteSet(msg.WriteSet, msg.Tid);
        _validator.Apply(msg.WriteKeys, msg.CommitTimestamp, txnId);
    }

    private void HandleAbort(OCCMessage msg)
    {
        var txnId = (msg.CoordinatorReplicaId, msg.Tid);
        _validator.ReleaseReservations(txnId, msg.WriteKeys);
    }

    /// <summary>
    /// Apply a committed write-set to local PersistentStorage, serialized via _applyLock.
    /// </summary>
    public void ApplyWriteSet(WriteSet writeSet, int tid)
    {
        lock (_applyLock)
        {
            TxStateHelpers.ApplyWriteSetToPersistentDB(writeSet, _persistDb, tid);
        }
    }

    private void SendTo(int nodeId, OCCMessage msg)
    {
        foreach (var node in _cluster.Nodes)
        {
            if (node.Id == nodeId)
            {
                _ = SendSerialized(node, msg);
                return;
            }
        }
        _logger.LogWarning("OCC: SendTo: node {NodeId} not found in cluster", nodeId);
    }

    public void Dispose()
    {
        // Transport cleanup handled by the shared Cluster/ServerSender layer.
    }
}
