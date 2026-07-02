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

namespace Minerva.DB_Server.TwoPLModule;

/// <summary>
/// IReceivedRequestHandler adapter: dispatches inbound TwoPLMessages to the coordinator.
/// Used by Server.HandleServerMessageAsync for the TwoPLMsg stream.
/// </summary>
public class ReceivedTwoPLHandler : IReceivedRequestHandler<TwoPLMessage>
{
    private readonly TwoPLLockCoordinator _coordinator;

    public ReceivedTwoPLHandler(TwoPLLockCoordinator coordinator)
    {
        _coordinator = coordinator;
    }

    public void HandleMessage(TwoPLMessage message) => _coordinator.DispatchMessage(message);
}

/// <summary>
/// Coordinates 2PL locking across replicas using the shared network layer.
///
/// Owns the local TwoPLLockManager. Outbound messages use per-node serialized sends
/// (P0-1: prevents concurrent NetworkStream.WriteAsync interleaving to the same peer stream).
///
/// AcquireAsync: grant locally + broadcast LockRequest; wait for LockReply from
/// all peer nodes (with timeout). Returns Granted or Denied.
///
/// CommitReplicate: apply locally + broadcast Unlock-with-writes, then release locks ONLY after
///                  all replicas ack (synchronous replication; committing locks are non-woundable).
/// AbortRelease:  full-table local release + broadcast Unlock-with-null-writes (P0-2: catches
///                any lock granted but not yet tracked in HeldWriteKeys/HeldReadKeys).
///
/// Inbound dispatch:
///   LockRequest -> TryGrant -> reply point-to-point
///   LockReply   -> resolve pending TCS
///   Unlock      -> apply writes (if present) then release local locks (P0-3: atomic at peer);
///                  on commit (writes present) also ack the coordinator
///   UnlockAck   -> count replica apply-acks; release the committed txn's locks once all are in
///   Wound       -> mark target txn's Wounded flag
/// </summary>
public class TwoPLLockCoordinator : IDisposable
{
    private readonly int _selfId;
    private readonly int _numReplicas;
    private readonly int[] _replicaPriority;
    private readonly Cluster _cluster;
    private readonly PersistentStorage _persistDb;
    private readonly TwoPLLockManager _lockManager = new();

    // Serializes write-set application to PersistentStorage. ApplyWriteSetToPersistentDB guards
    // each per-database store with its own lock, but the secondary index CustomerIndexByLastName
    // is a GLOBAL structure not covered by per-key 2PL locks (two txns writing different customer
    // rows that share a last name mutate the same index bucket). 2PL applies concurrently from
    // many threads (local Complete() workers + remote HandleUnlock on the ThreadPool), so all
    // applies AND the GetCustomerByLastName index read are serialized through this lock.
    // Minerva does not need this — its applies run single-threaded on the commit thread.
    private readonly object _applyLock = new();

    // Active local transactions, keyed by (coordinatorReplicaId, tid)
    private readonly ConcurrentDictionary<(int, int), TwoPLTransaction> _activeTxns = new();

    // Pending LockReply matches: RequestId -> TCS
    private readonly ConcurrentDictionary<Guid, PendingLockRequest> _pending = new();

    // Pending commits awaiting peer apply-acks (synchronous-replication commit): (replica,tid) ->
    // remaining ack count + the txn whose locks to release once every peer has applied the write.
    private readonly ConcurrentDictionary<(int, int), PendingCommit> _pendingCommits = new();

    // P0-1: per-node send semaphores to serialize outbound writes on the same TwoPLMsg stream.
    private readonly ConcurrentDictionary<int, SemaphoreSlim> _sendLocks = new();

    private readonly ILogger _logger = LoggerManager.GetLogger();

    private const int LockTimeoutMs = 30_000;

    private sealed class PendingLockRequest
    {
        public int ExpectedReplies;
        public int GrantCount;
        public int DenyCount;
        public readonly TaskCompletionSource<LockGrantResult> Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PendingCommit
    {
        public int ExpectedAcks;
        public TwoPLTransaction Tx;
    }

    public TwoPLLockCoordinator(int selfId, int[] replicaPriority, Cluster cluster, PersistentStorage persistDb)
    {
        _selfId = selfId;
        _replicaPriority = replicaPriority;
        _numReplicas = cluster.Nodes.Length;
        _cluster = cluster;
        _persistDb = persistDb;
    }

    public void RegisterTransaction(TwoPLTransaction tx)
    {
        _activeTxns[(tx.CoordinatorReplicaId, tx.Tid)] = tx;
    }

    public void UnregisterTransaction(TwoPLTransaction tx)
    {
        _activeTxns.TryRemove((tx.CoordinatorReplicaId, tx.Tid), out _);
    }

    // P0-1: serialize all sends to a given peer so concurrent ThreadPool callers don't
    // interleave bytes on the same TwoPLMsg NetworkStream.
    private async Task SendSerialized(Node node, TwoPLMessage msg)
    {
        var sem = _sendLocks.GetOrAdd(node.Id, _ => new SemaphoreSlim(1, 1));
        await sem.WaitAsync();
        try
        {
            await node.Sender.SendMessage(msg, ServerMessageTypes.TwoPLMsg);
        }
        finally
        {
            sem.Release();
        }
    }

    /// <summary>
    /// Acquire a lock on a key for the given transaction.
    /// Grants locally and broadcasts to peers; waits for all responding replies.
    /// </summary>
    public async Task<LockGrantResult> AcquireAsync(
        TwoPLTransaction tx,
        string lockKey,
        LockMode2PL mode)
    {
        if (tx.Wounded)
            throw new WoundedException($"Transaction {tx.Tid} was wounded before lock acquire", tx);

        // Local grant — priority = (pinned start timestamp, replica tie-break, stable PriorityTid)
        var localWounded = new HashSet<(int, int)>();
        var localResult = _lockManager.TryGrant(
            (tx.CoordinatorReplicaId, tx.Tid),
            new TwoPLPriority(tx.PriorityTimestamp, _replicaPriority[tx.CoordinatorReplicaId], tx.PriorityTid),
            mode,
            lockKey,
            localWounded);

        // Process locally wounded txns
        foreach (var woundedId in localWounded)
        {
            if (_activeTxns.TryGetValue(woundedId, out var woundedTx))
                woundedTx.Wounded = true;
        }

        if (localResult == LockGrantResult.Denied)
            return LockGrantResult.Denied;

        // Broadcast to peers
        if (_numReplicas <= 1)
            return LockGrantResult.Granted;

        var requestId = Guid.NewGuid();
        var peers = GetPeerNodes();
        var pending = new PendingLockRequest { ExpectedReplies = peers.Count };
        _pending[requestId] = pending;

        var msg = new TwoPLMessage
        {
            Type = TwoPLMessageType.LockRequest,
            RequestId = requestId,
            CoordinatorReplicaId = tx.CoordinatorReplicaId,
            Tid = tx.Tid,
            PriorityTimestamp = tx.PriorityTimestamp,  // primary Wound-Wait key
            PriorityReplica = _replicaPriority[tx.CoordinatorReplicaId],
            PriorityTid = tx.PriorityTid,  // P1-3: stable priority tid (tie-break)
            LockMode = mode,
            LockKey = lockKey,
        };

        // P0-1: serialized per-node sends replace BroadcastMessage
        foreach (var node in peers)
            _ = SendSerialized(node, msg);

        // Wait for all responses with timeout; ignore non-responders
        using var cts = new CancellationTokenSource(LockTimeoutMs);
        try
        {
            var result = await pending.Tcs.Task.WaitAsync(cts.Token);
            return result;
        }
        catch (OperationCanceledException)
        {
            _pending.TryRemove(requestId, out var timedOutPending);
            // P1-4: if any explicit DENY arrived before/during timeout, respect it
            if (timedOutPending != null && Volatile.Read(ref timedOutPending.DenyCount) > 0)
            {
                _logger.LogWarning("2PL lock acquire timeout for req {ReqId}, but explicit DENY received — returning Denied", requestId);
                return LockGrantResult.Denied;
            }
            // Timeout with only non-responders — treat as granted (let it crash philosophy)
            _logger.LogWarning("2PL lock acquire timeout for req {ReqId}, treating non-responders as granted", requestId);
            return LockGrantResult.Granted;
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
    /// Commit path with SYNCHRONOUS REPLICATION (no failures assumed, so no 2PC — just broadcast
    /// + wait). Apply the write-set locally, broadcast it to peers, and ack the client as soon as
    /// Complete returns — but DEFER releasing this txn's locks until every peer has applied the
    /// write and acked (HandleUnlockAck). Releasing a lock before the committed value reaches a
    /// replica would let a reader that acquires the freed lock there read a stale value — a
    /// serializability violation. While waiting, the txn's write locks are pinned non-woundable
    /// so the all-replicas-grant rule keeps the key invisible until the value is everywhere.
    /// </summary>
    public void CommitReplicate(TwoPLTransaction tx)
    {
        var txnId = (tx.CoordinatorReplicaId, tx.Tid);

        // Atomically confirm we still hold every write lock and pin them non-woundable for the
        // commit. If one was wounded away during the handoff, the txn is doomed — abort and retry
        // (committing now would lose an update / expose a stale read). This single critical section
        // is what makes the commit atomic w.r.t. Wound-Wait, on a single node AND across replicas.
        if (!_lockManager.TryMarkCommitting(txnId, tx.HeldWriteKeys))
            throw new WoundedException($"2PL tx {tx.Tid} wounded during commit", tx);

        // Apply the committed write-set locally (safe now: write locks are non-woundable).
        ApplyWriteSet(tx.WS, tx.Tid);

        // Single node: only one replica, so the write is trivially "replicated" — release now.
        if (_numReplicas <= 1)
        {
            _lockManager.Release(txnId, tx.HeldWriteKeys, tx.HeldReadKeys);
            UnregisterTransaction(tx);
            return;
        }

        // Multi-node: register the pending commit, then broadcast the write-set. Release happens in
        // HandleUnlockAck once all peers have applied and acked.
        var peers = GetPeerNodes();
        _pendingCommits[txnId] = new PendingCommit { ExpectedAcks = peers.Count, Tx = tx };

        // P0-3: fold writes into Unlock so peer applies-then-releases atomically; peer then acks.
        var msg = new TwoPLMessage
        {
            Type = TwoPLMessageType.Unlock,
            CoordinatorReplicaId = tx.CoordinatorReplicaId,
            Tid = tx.Tid,
            WriteSet = tx.WS,
        };
        // P0-1: serialized per-node sends
        foreach (var node in peers)
            _ = SendSerialized(node, msg);
    }

    // Release a committed txn's locks after replication is confirmed (all peers acked).
    private void ReleaseCommittedLocks(TwoPLTransaction tx)
    {
        _lockManager.Release((tx.CoordinatorReplicaId, tx.Tid), tx.HeldWriteKeys, tx.HeldReadKeys);
        UnregisterTransaction(tx);
    }

    /// <summary>
    /// Abort path: full-table local release + broadcast Unlock with null write-set.
    /// P0-2: full-table sweep catches any lock granted before it was recorded in HeldWriteKeys/HeldReadKeys.
    /// </summary>
    public void AbortRelease(TwoPLTransaction tx)
    {
        // Full-table sweep (catches locks not yet in Held* lists)
        _lockManager.ReleaseAll((tx.CoordinatorReplicaId, tx.Tid));

        if (_numReplicas <= 1) return;

        var msg = new TwoPLMessage
        {
            Type = TwoPLMessageType.Unlock,
            CoordinatorReplicaId = tx.CoordinatorReplicaId,
            Tid = tx.Tid,
            WriteSet = null,
        };
        // P0-1: serialized per-node sends
        foreach (var node in GetPeerNodes())
            _ = SendSerialized(node, msg);
    }

    // ──────────────── Inbound dispatch ────────────────

    /// <summary>
    /// Called by ReceivedTwoPLHandler (via Server) when a message arrives from a peer.
    /// </summary>
    public void DispatchMessage(TwoPLMessage msg)
    {
        switch (msg.Type)
        {
            case TwoPLMessageType.LockRequest:
                HandleLockRequest(msg);
                break;
            case TwoPLMessageType.LockReply:
                HandleLockReply(msg);
                break;
            case TwoPLMessageType.Unlock:
                HandleUnlock(msg);
                break;
            case TwoPLMessageType.UnlockAck:
                HandleUnlockAck(msg);
                break;
            case TwoPLMessageType.Wound:
                HandleWound(msg);
                break;
            default:
                _logger.LogWarning("Unknown 2PL message type {Type}", msg.Type);
                break;
        }
    }

    private void HandleLockRequest(TwoPLMessage msg)
    {
        var localWounded = new HashSet<(int, int)>();
        // Priority from message: (start timestamp primary, replica + PriorityTid tie-breaks)
        var result = _lockManager.TryGrant(
            (msg.CoordinatorReplicaId, msg.Tid),
            new TwoPLPriority(msg.PriorityTimestamp, msg.PriorityReplica, msg.PriorityTid),
            msg.LockMode,
            msg.LockKey,
            localWounded);

        // Wound remote: send WoundMsg to the coordinator of each wounded txn
        foreach (var woundedId in localWounded)
        {
            // Wound local if present
            if (_activeTxns.TryGetValue(woundedId, out var woundedTx))
                woundedTx.Wounded = true;

            // Send wound message to the coordinator of the wounded txn
            int coordinatorId = woundedId.Item1;
            if (coordinatorId != _selfId)
            {
                var woundMsg = new TwoPLMessage
                {
                    Type = TwoPLMessageType.Wound,
                    CoordinatorReplicaId = woundedId.Item1,
                    Tid = woundedId.Item2,
                };
                SendTo(coordinatorId, woundMsg);
            }
        }

        // Reply to the requestor's coordinator
        var reply = new TwoPLMessage
        {
            Type = TwoPLMessageType.LockReply,
            RequestId = msg.RequestId,
            CoordinatorReplicaId = msg.CoordinatorReplicaId,
            Tid = msg.Tid,
            Granted = result == LockGrantResult.Granted,
        };
        SendTo(msg.CoordinatorReplicaId, reply);
    }

    private void HandleLockReply(TwoPLMessage msg)
    {
        if (!_pending.TryGetValue(msg.RequestId, out var pending))
            return;

        if (msg.Granted)
            Interlocked.Increment(ref pending.GrantCount);
        else
            Interlocked.Increment(ref pending.DenyCount);

        int total = Interlocked.Decrement(ref pending.ExpectedReplies);
        if (total <= 0)
        {
            _pending.TryRemove(msg.RequestId, out _);
            if (pending.DenyCount > 0)
                pending.Tcs.TrySetResult(LockGrantResult.Denied);
            else
                pending.Tcs.TrySetResult(LockGrantResult.Granted);
        }
    }

    private void HandleUnlock(TwoPLMessage msg)
    {
        // P0-3: apply writes FIRST, then release — atomic at the peer (no window where lock
        // is dropped before the committed value lands in persistent storage).
        if (msg.WriteSet != null)
            ApplyWriteSet(msg.WriteSet, msg.Tid);
        _lockManager.ReleaseAll((msg.CoordinatorReplicaId, msg.Tid));

        // Commit (WriteSet present, even if empty) → ack the coordinator so it releases its OWN
        // locks only after the committed value has reached this replica. Abort (WriteSet == null)
        // needs no ack — the coordinator released immediately, there is nothing to make visible.
        if (msg.WriteSet != null)
        {
            SendTo(msg.CoordinatorReplicaId, new TwoPLMessage
            {
                Type = TwoPLMessageType.UnlockAck,
                CoordinatorReplicaId = msg.CoordinatorReplicaId,
                Tid = msg.Tid,
            });
        }
    }

    private void HandleUnlockAck(TwoPLMessage msg)
    {
        var txnId = (msg.CoordinatorReplicaId, msg.Tid);
        if (!_pendingCommits.TryGetValue(txnId, out var pc))
            return; // already released, or not a tracked commit

        // Wait for every peer; release only when the last ack lands (the write is now everywhere).
        if (Interlocked.Decrement(ref pc.ExpectedAcks) > 0)
            return;

        if (_pendingCommits.TryRemove(txnId, out var done))
            ReleaseCommittedLocks(done.Tx);
    }

    /// <summary>
    /// Apply a committed write-set to local PersistentStorage. Serialized via _applyLock so the
    /// shared CustomerIndexByLastName secondary index (not covered by per-key 2PL locks) is never
    /// mutated by two threads at once. Called by both the local commit path (TwoPLTransaction.
    /// Complete) and the remote Unlock-with-writes path (HandleUnlock).
    /// </summary>
    public void ApplyWriteSet(WriteSet writeSet, int tid)
    {
        lock (_applyLock)
        {
            TxStateHelpers.ApplyWriteSetToPersistentDB(writeSet, _persistDb, tid);
        }
    }

    /// <summary>
    /// Snapshot the customer keys for a (warehouse, district, lastName) bucket under _applyLock so
    /// the read does not race a concurrent index mutation. Returns the bucket's keys copied out
    /// (caller does the per-key Gets outside the lock), or null if the bucket is absent.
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

    private void HandleWound(TwoPLMessage msg)
    {
        var txnId = (msg.CoordinatorReplicaId, msg.Tid);
        if (_activeTxns.TryGetValue(txnId, out var tx))
            tx.Wounded = true;
    }

    // ──────────────── Point-to-point send via shared layer ────────────────

    /// <summary>
    /// Send a message to a specific node by its ID. Fire-and-forget, serialized (P0-1).
    /// </summary>
    private void SendTo(int nodeId, TwoPLMessage msg)
    {
        foreach (var node in _cluster.Nodes)
        {
            if (node.Id == nodeId)
            {
                _ = SendSerialized(node, msg);
                return;
            }
        }
        _logger.LogWarning("2PL: SendTo: node {NodeId} not found in cluster", nodeId);
    }

    public void Dispose()
    {
        // Transport cleanup is handled by the shared Cluster/ServerSender layer.
    }
}
