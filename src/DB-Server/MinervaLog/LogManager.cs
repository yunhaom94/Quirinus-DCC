using System;
using System.Collections.Generic;
using Minerva.DB_Server.ConflictResolver;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;
using System.Threading;
using System.Threading.Tasks;
using Minerva.DB_Server.QueryExecutor;
using System.Diagnostics;
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network;
using System.Linq;
using Minerva.DB_Server.Raft;
using Minerva.DB_Server.Network.Protos;
using System.Threading.Channels;
using DotNext.Net.Cluster.Consensus.Raft;

namespace Minerva.DB_Server.MinervaLog;


public delegate void TxCompleteHandler(int tid, bool executed = false, string result = null);

/// <summary>
/// This is the class that handles coordination of the global log of batches.
/// </summary>
public class GlobalLogManager
{

    public const bool ENABLE_OCC = false;
    public const bool ENABLE_RAFT = false;
    public const int RTT = 0;

    public int ReplicaId { get; init; }
    public bool IsCoordinator { get; set; }

    //public DictionaryStorage CurrentTemporaryState { get; set; }

    // index is replica id, and the list is the log of received batches from that replica
    // local replica's batch is not maintained in ths list
    public List<Batch>[] GlobalLogs { get; init; }
    public int CurrentEpochId { get; private set; } = 0;

    public TxCompleteHandler TxCompleteHandler { set; get; }

    // index is batchid, hashset is for unique replica ids that have acknowledged the batch
    public ConcurrentDictionary<int, ConcurrentBag<int>> ReceivedAcknowledgementCount { get; init; } = [];
    private int _majority;

    private int[] LastCommittedIndices;
    private int[] LastRequestConsistentCut;
    private int[] LastPoAIndices;
    private int[] ClusterEpoch;
    private readonly MinervaConfig _config;
    private readonly PersistentStorage _persistedDB;
    private readonly DeterministicExecutor _deterministicExecutor;
    private readonly SpeculativeTxExecutor _occExecutor;
    private readonly Minerva.DB_Server.CRDT.CRDTCounterStore _crdtCounterStore;
    private readonly ILogConnections _connection;
    public readonly RaftManager RaftNode;
    private readonly ConflictGraphSolver _solver;

    public int CurrentBatchId { get; private set; }
    public Batch CurrentBatch { get; private set; }

    private bool _configured = false;

    public bool HiContentionMode = !ENABLE_OCC;
    private int _probeCounter;

    // While in HC mode, 1 in this many transactions runs the full OCC path as a probe.
    public const int HC_PROBE_EVERY = 32;
    // Minimum OCC-executed txns in a consistent cut before the HC exit rule has a meaningful sample.
    public const int HC_MIN_PROBE_SAMPLE = 10;

    // Wake-up signals for the commit-pipeline threads. Each thread blocks on Wait(interval):
    // it wakes immediately when the signal is Set (batch overflow, PoA advance, Raft apply) and
    // otherwise falls back at the epoch interval, the same way the original poll loop ticked.
    private readonly ManualResetEventSlim _localEpochSignal = new(false);
    private readonly ManualResetEventSlim _globalEpochSignal = new(false);
    private readonly ManualResetEventSlim _commitHandlerSignal = new(false);


    private ILogger _logger = LoggerManager.GetLogger();

    public GlobalLogManager(MinervaConfig config, Cluster cluster, PersistentStorage persistedDB, SpeculativeTxExecutor occExecutor, DeterministicExecutor deterministicExecutor, ILogConnections logConnection, RaftManager raftManager, Minerva.DB_Server.CRDT.CRDTCounterStore crdtCounterStore = null)
    {
        _config = config;
        _persistedDB = persistedDB;
        _occExecutor = occExecutor;
        _deterministicExecutor = deterministicExecutor;
        _connection = logConnection;
        _crdtCounterStore = crdtCounterStore;
        _solver = new ConflictGraphSolver(_persistedDB);
        RaftNode = raftManager;
        RaftNode.OnLeaderChanged += SetCoordinator;
        RaftNode.OnEntryApplied += () => _commitHandlerSignal.Set();

        ReplicaId = cluster.SelfNode.Id;
        int numNodes = cluster.Nodes.Length;
        GlobalLogs = new List<Batch>[numNodes];
        LastCommittedIndices = new int[numNodes];
        LastRequestConsistentCut = new int[numNodes];
        LastPoAIndices = new int[numNodes];
        ClusterEpoch = new int[numNodes];
        for (int i = 0; i < numNodes; i++)
        {

            GlobalLogs[i] = [];
            LastCommittedIndices[i] = -1;
            LastRequestConsistentCut[i] = -1;
            LastPoAIndices[i] = -1;
            ClusterEpoch[i] = -1;
        }

        // _majority = (int)Math.Ceiling(numNodes / 2.0f);
        _majority = numNodes; // assume no failures for now, also there is the request batch starvation issue again when isolation is lower

        _occExecutor.SetNewTempStates([]);
    }

    public void SetCoordinator(RaftClusterMember leader)
    {
        if (_running && ENABLE_RAFT)
        {
            bool isLeader = RaftNode.IsCurrentNodeLeader;

            if (isLeader)
            {
                _logger.LogInformation("This node is elected as the new Raft leader");
                if (CurrentEpochId > 0) // if it's the first time becoming leader, then we can just start from epoch 0, otherwise we need to increment the epoch to avoid confusion with the previous leader's epoch
                    CurrentEpochId++;
                IsCoordinator = true;
            }
            else
            {
                IsCoordinator = false;
            }
        }
    }


    public void Configure(bool isCoordinator)
    {
        IsCoordinator = isCoordinator;

        CurrentBatchId = 0;
        CurrentBatch = new Batch(0, ReplicaId);

        _configured = true;
        _logger.LogInformation("OCC Mode is set to {OCCMode}", ENABLE_OCC ? "ENABLED" : "DISABLED");
    }

    // Monotonic millisecond clock (Environment.TickCount64) for the hot-path epoch timer checks —
    // far cheaper than DateTime.Now, which reads the local time zone on every call. Seeded in the
    // past so the first epoch fires immediately, matching the old DateTime.MinValue behavior.
    private long _lastGlobalCommitTime = Environment.TickCount64 - 60_000;
    private long _lastLocalCommitTime = Environment.TickCount64 - 60_000;

    private volatile bool _running = true;
    private int _lastCommittedEpochId = -1;

    public void RunTicker()
    {
        var t1 = new Thread(LocalEpochThread)
        {
            Name = "LocalEpochThread",
            Priority = ThreadPriority.Highest,
            IsBackground = true,
        };
        var t2 = new Thread(GlobalEpochThread)
        {
            Name = "GlobalEpochThread",
            Priority = ThreadPriority.Highest,
            IsBackground = true,
        };
        var t3 = new Thread(CommitHandlerThread)
        {
            Name = "CommitHandlerThread",
            Priority = ThreadPriority.Highest,
            IsBackground = true,
        };
        var t4 = new Thread(GarbageCollectThread)
        {
            Name = "GarbageCollectThread",
            IsBackground = true,
        };

        t1.Start();
        t2.Start();
        t3.Start();
        t4.Start();
    }

    private void GarbageCollectThread()
    {
        while (_running && ENABLE_RAFT)
        {
            Thread.Sleep(500);
            GarbageCollect();
        }
    }


    private void LocalEpochThread()
    {
        while (_running)
        {
            _localEpochSignal.Wait(_config.LocalEpochInterval);
            _localEpochSignal.Reset();

            if (!_running) break;

            if (((Environment.TickCount64 - _lastLocalCommitTime) > _config.LocalEpochInterval || CurrentBatch.Size > _config.MaxBatchSize) && (CurrentBatch.Transactions.Count > 0 || CurrentBatchId == 0))
            {
                LocalBatchComplete();
                _lastLocalCommitTime = Environment.TickCount64;
            }
        }
    }

    private void GlobalEpochThread()
    {
        while (_running)
        {
            _globalEpochSignal.Wait(_config.CoordinatorGlobalEpochInterval);
            _globalEpochSignal.Reset();

            if (!_running) break;

            if (IsCoordinator &&
            (Environment.TickCount64 - _lastGlobalCommitTime) > _config.CoordinatorGlobalEpochInterval)
            {

                bool flag = false;

                for (int i = 0; i < LastPoAIndices.Length; i++)
                {
                    if (LastPoAIndices[i] < 0)
                    {
                        // lets make sure everything is initialized before we start the global commit process
                        flag = false;
                        break;
                    }
                    else if (LastPoAIndices[i] > LastRequestConsistentCut[i])
                    {
                        flag = true;
                    }
                }


                if (flag)
                {
                    int[] tmpPoAIndices = new int[LastPoAIndices.Length];
                    Array.Copy(LastPoAIndices, tmpPoAIndices, LastPoAIndices.Length);

                    _logger.LogTrace("[GlobalEpochThread] Initiating global commit at epoch {EpochId} with indices {LastPoAIndices}", CurrentEpochId, string.Join(", ", LastPoAIndices));

                    if (ENABLE_RAFT)
                    {
                        RaftNode.LeaderReplicate([.. tmpPoAIndices], CurrentEpochId).Wait();
                    }
                    else
                    {
                        _connection.SendCommittedGlobalCommitIdx(tmpPoAIndices, CurrentEpochId);
                        RaftNode.LogNonRaft.Add([.. tmpPoAIndices]);
                        _commitHandlerSignal.Set();
                    }

                    _logger.LogTrace("[GlobalEpochThread] Epoch {EpochId} with indices {LastPoAIndices} replicated", CurrentEpochId, string.Join(", ", tmpPoAIndices));


                    _lastGlobalCommitTime = Environment.TickCount64;
                    CurrentEpochId++;
                    Array.Copy(tmpPoAIndices, LastRequestConsistentCut, LastPoAIndices.Length);
                }

            }
        }
    }

    private void CommitHandlerThread()
    {
        while (_running)
        {
            _commitHandlerSignal.Wait(500);
            _commitHandlerSignal.Reset();
            if (!_running) break;

            try
            {
                // Read only the *new* cuts since the last commit instead of deep-copying the entire
                // (unboundedly growing) Raft log on every wake. LogCount is O(1) and TryGetCut fetches
                // a single cut.
                int commitTo = ENABLE_RAFT ? RaftNode.LogCount : RaftNode.LogNonRaft.Count;

                if (commitTo > _lastCommittedEpochId + 1)
                {
                    for (int i = _lastCommittedEpochId + 1; i < commitTo; i++)
                    {
                        int[] cut;
                        if (ENABLE_RAFT)
                        {
                            if (!RaftNode.TryGetCut(i, out cut))
                            {
                                break;
                            }
                        }
                        else
                        {
                            var nonRaft = RaftNode.LogNonRaft;
                            if (i >= nonRaft.Count || nonRaft[i] is null)
                            {
                                break;
                            }
                            cut = [.. nonRaft[i]];
                        }

                        HandleRaftCommit([.. cut], i);
                        _lastCommittedEpochId = i;
                    }

                    ClusterEpoch[ReplicaId] = _lastCommittedEpochId;
                    _connection.BroadcastAtEpoch(ReplicaId, _lastCommittedEpochId);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[GlobalCommit] Exception in CommitHandlerThread: {Message} {StackTrace}", ex.Message, ex.StackTrace);
                throw;
            }
        }
    }

    public void Stop()
    {
        _running = false;
        // Wake every thread so it observes _running == false instead of sleeping out its timeout.
        _localEpochSignal.Set();
        _globalEpochSignal.Set();
        _commitHandlerSignal.Set();
    }

    public void HandleRaftCommit(int[] ConsistentCutIndices, int epochId)
    {
        // formatted as "1,2,3:4" where 1,2,3 are the indices and 4 is the epochId
        if (!_configured)
        {
            throw new InvalidOperationException("GlobalLogManager is not initialized.");
        }

        try
        {
            GlobalCommit(ConsistentCutIndices, epochId);
            Array.Copy(ConsistentCutIndices, LastCommittedIndices, ConsistentCutIndices.Length);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[GlobalCommit] Exception during global commit: {Message} {StackTrace}", ex.Message, ex.StackTrace);
            throw;
        }
    }


    private Channel<WriteSet> _applyPDBChannel;
    public void GlobalCommit(int[] ConsistentCutIndices, int epochId)
    {
        Stopwatch sw = Stopwatch.StartNew();
        _logger.LogTrace("[GlobalCommit] Starting global commit {EpochId} with {ConsistentCutIndices} : {LastCommittedIndices}", epochId, string.Join(", ", ConsistentCutIndices), string.Join(", ", LastCommittedIndices));

        RequestMissingBatches(ConsistentCutIndices);

        var batchesToCommit = CollectBatches(ConsistentCutIndices);

        if (batchesToCommit.Length == 0)
        {
            _logger.LogTrace("[GlobalCommit] No batches to commit in epoch {EpochId}", epochId);
            return;
        }


        Stopwatch sw2 = Stopwatch.StartNew();
        int goodTxCount = _solver.FindConflicts(batchesToCommit, GlobalLogs.Length, _config.SolverExact, _config.IsolationLevelType);
        _solver.Reset();
        sw2.Stop();
        //_logger.LogTrace("[GlobalCommit] Conflict detection for epoch {EpochId} took {ElapsedMilliseconds} ms", epochId, sw2.Elapsed.TotalMilliseconds);


        sw2.Restart();
        // we want to sort by both replica id and transaction id
        List<TransactionRecord>[] toReExecute = new List<TransactionRecord>[GlobalLogs.Length];
        for (int i = 0; i < GlobalLogs.Length; i++)
        {
            toReExecute[i] = [];
        }
        List<TransactionRecord>[] orderedStales = new List<TransactionRecord>[GlobalLogs.Length];
        for (int i = 0; i < GlobalLogs.Length; i++)
        {
            orderedStales[i] = [];
        }
        List<TransactionRecord>[] nonExecuted = new List<TransactionRecord>[GlobalLogs.Length];
        for (int i = 0; i < GlobalLogs.Length; i++)
        {
            nonExecuted[i] = [];
        }

        int txCountRaw = 0;
        int txCount = 0;

        // RC/RU: the valid set may contain multiple writers to the same key; apply them in a
        // deterministic total order (same as re-execution: position in ReplicaPriority, then tid)
        // so every replica converges to the same state (last-writer-wins, intentional).
        // SER/SI: valid set is always an independent set — order never matters; leave path unchanged.
        bool orderedApply = _config.IsolationLevelType is IsolationLevel.RC or IsolationLevel.RU;
        bool useBackgroundThread = !orderedApply && goodTxCount > 200;
        var validOrdered = new List<(int, TransactionRecord)>();

        Thread applyThread = null;
        if (useBackgroundThread)
        {
            _applyPDBChannel = Channel.CreateUnbounded<WriteSet>();
            // Apply valid write-sets on a dedicated thread, concurrently with the
            // batch scan below that feeds the channel. Drain *synchronously* on this
            // thread (no thread-pool hop, no discarded async Task) so that the
            // applyThread.Join() further down is a real barrier: every valid write
            // is guaranteed to have landed before deterministic re-execution reads
            // the persistent DB. The previous code started an async consumer, threw
            // away its Task, and Join()ed only the launcher thread — so re-execution
            // (and the next epoch) could read a still-being-applied DB, producing
            // non-deterministic results and replica divergence.
            var reader = _applyPDBChannel.Reader;
            applyThread = new Thread(() =>
            {
                while (reader.WaitToReadAsync().AsTask().GetAwaiter().GetResult())
                {
                    while (reader.TryRead(out var writeSet))
                    {
                        TxStateHelpers.ApplyWriteSetToPersistentDB(writeSet, _persistedDB, epochId);
                    }
                }
            });
            applyThread.Start();
        }

        _occExecutor.SetNewTempStates();


        foreach (var r in batchesToCommit)
        {
            foreach (var batch in r)
            {
                foreach (var tx in batch.Transactions)
                {
                    txCountRaw++;

                    // CRDT: fold this committed transaction's commutative counter ops into the
                    // persisted store exactly once, regardless of OCC conflict status. Re-execution
                    // (below) only redoes the OCC fields and does not touch counters.
                    _crdtCounterStore?.ApplyOps(tx.Ops);

                    if (tx.ConflictStatus == TxConflict.None)
                    {
                        if (orderedApply)
                        {
                            // Collect for deferred ordered apply after the scan (RC/RU).
                            validOrdered.Add((batch.SourceReplicaId, tx));
                        }
                        else if (useBackgroundThread)
                        {
                            // write non-conflicting transactions to the database
                            // Send WriteSet to background thread via channel
                            _applyPDBChannel.Writer.TryWrite(tx.WriteSet);
                        }
                        else
                        {
                            TxStateHelpers.ApplyWriteSetToPersistentDB(tx.WriteSet, _persistedDB, epochId);
                        }

                        // only notify the transaction completion if it is my batch
                        if (batch.SourceReplicaId == ReplicaId && TxCompleteHandler is not null)
                        {
                            TxCompleteHandler(tx.Tid);
                        }
                        txCount += 1;
                    }
                    else if (tx.ConflictStatus == TxConflict.Conflict)
                    {
                        toReExecute[batch.SourceReplicaId].Add(tx);
                        _persistedDB.ReExOriginalTransactions.Add((batch.SourceReplicaId, tx.Tid));
                    }
                    else if (tx.ConflictStatus == TxConflict.Stale)
                    {
                        orderedStales[batch.SourceReplicaId].Add(tx);
                        _persistedDB.ReExOriginalTransactions.Add((batch.SourceReplicaId, tx.Tid));
                    }
                    else if (tx.ConflictStatus == TxConflict.NonExecuted)
                    {
                        nonExecuted[batch.SourceReplicaId].Add(tx);
                        _persistedDB.ReExOriginalTransactions.Add((batch.SourceReplicaId, tx.Tid));
                    }

                }
                batch.Status = BatchStatus.Committed;
            }
        }

        int stalesCount = orderedStales.Sum(q => q.Count);
        int ConflictedTx = toReExecute.Sum(q => q.Count);
        int NonLocalExecutedTx = nonExecuted.Sum(q => q.Count);

        // Signal completion and wait for background thread to finish (SER/SI only)
        if (useBackgroundThread)
        {
            _applyPDBChannel.Writer.Complete();
            applyThread.Join();
        }

        // RC/RU: apply valid write-sets in deterministic order (convergent last-writer-wins)
        if (orderedApply)
        {
            foreach (var rec in OrderValidForApply(validOrdered, _config.ReplicaPriority))
                TxStateHelpers.ApplyWriteSetToPersistentDB(rec.WriteSet, _persistedDB, epochId);
        }

        sw2.Stop();
        //_logger.LogTrace("[GlobalCommit] Applying non-conflicting transactions for epoch {EpochId} took {ElapsedMilliseconds} ms", epochId, sw2.Elapsed.TotalMilliseconds);

        sw2.Restart();

        _deterministicExecutor.DeterministicExecutionAsync(orderedStales, _config.ReplicaPriority, TxCompleteHandler, epochId).Wait();
        _deterministicExecutor.DeterministicExecutionAsync(toReExecute, _config.ReplicaPriority, TxCompleteHandler, epochId).Wait();
        _deterministicExecutor.DeterministicExecutionAsync(nonExecuted, _config.ReplicaPriority, TxCompleteHandler, epochId).Wait();
        sw2.Stop();
        //_logger.LogTrace("[GlobalCommit] Re-executing took {ElapsedMilliseconds} ms", sw2.Elapsed.TotalMilliseconds);

        if (!IsCoordinator)
        {
            CurrentEpochId = epochId;
        }


        _lastGlobalCommitTime = Environment.TickCount64;


        Stats.TotalAppliedTx += txCountRaw;
        Stats.StaledTxs += stalesCount;
        Stats.ConflictedTx += ConflictedTx;
        Stats.NonLocalExecutedTx += NonLocalExecutedTx;

        _logger.LogTrace("[GlobalCommit] Epoch {EpochId} committed with {txCountRaw} transactions (stales: {stalesCount}, conflict: {reExecuteCount}, non-local: {NonLocalExecutedTx})", epochId, txCountRaw, stalesCount, ConflictedTx, NonLocalExecutedTx);
        ////_logger.LogTrace("[GlobalCommit] Distance to PoA: {DistanceToPoA} sum {distance sum}", string.Join(", ", LastPoAIndices.Select((poa, i) => poa - LastCommittedIndices[i])), LastPoAIndices.Zip(LastCommittedIndices, (poa, last) => poa - last).Sum());
        sw.Stop();
        //_logger.LogTrace("[GlobalCommit] Epoch {EpochId} commit took {ElapsedMilliseconds} ms", epochId, sw.Elapsed.TotalMilliseconds);

        if (ENABLE_OCC)
        {
            bool next = NextHiContentionMode(HiContentionMode, txCount, stalesCount, ConflictedTx);
            if (next != HiContentionMode)
            {
                Interlocked.Exchange(ref HiContentionMode, next);
                _logger.LogTrace("[GlobalCommit] {Transition} high contention mode (valid {Valid}, stale {Stale}, conflict {Conflict})",
                    next ? "Entering" : "Exiting", txCount, stalesCount, ConflictedTx);
            }
        }

    }

    private void RequestMissingBatches(int[] ConsistentCutIndices)
    {
        int repeat = 1;
        while (true)
        {
            HashSet<(int, int)> _missingBatches = [];
            // Request batches that are not available in the global log

            for (int i = 0; i < GlobalLogs.Length; i++)
            {

                if (ConsistentCutIndices[i] < LastCommittedIndices[i])
                {
                    _logger.LogError("{log}", string.Join(',', RaftNode.GetLog().Result));
                }

                Debug.Assert(ConsistentCutIndices[i] >= LastCommittedIndices[i], $"Consistent cut index {ConsistentCutIndices[i]} should be greater than or equal to last committed index {LastCommittedIndices[i]} for replica {i}");

                LastPoAIndices[i] = Math.Max(LastPoAIndices[i], LastCommittedIndices[i]);

                for (int j = LastCommittedIndices[i] + 1; j <= ConsistentCutIndices[i]; j++)
                {
                    if (GlobalLogs[i].Count <= j || GlobalLogs[i][j] is null)
                    {
                        //_logger.LogTrace("[RequestMissingBatches] Missing batch {ReplicaId}:{BatchId}", i, j);
                        _missingBatches.Add((i, j));

                        while (GlobalLogs[i].Count <= j)
                        {
                            GlobalLogs[i].Add(null); // Ensure the log has enough space
                        }
                    }
                }
            }

            if (_missingBatches.Count > 0)
            {

                string missingBatchStr = string.Join(", ", _missingBatches.Select(b => $"{b.Item1}:{b.Item2}"));

                _logger.LogTrace("[RequestMissingBatches] Requesting the following missing batches {missing}", missingBatchStr);
                _connection.RequestBatches([.. _missingBatches]);
            }
            else
            {
                return;
            }
            Thread.Sleep(Math.Min(repeat * 2, 20)); // wait for batches to arrive
            repeat++;
        }
    }

    /// <summary>
    /// Collects all the batches from the last committed indices to the cut indices, and 
    /// merge the chains from the same replica into a single chain
    /// </summary>
    /// <param name="ConsistentCutIndices"></param>
    private List<Batch>[] CollectBatches(int[] ConsistentCutIndices)
    {
        List<Batch>[] batchesToCommit = new List<Batch>[GlobalLogs.Length];
        for (int i = 0; i < GlobalLogs.Length; i++)
        {
            batchesToCommit[i] = [];
        }

        for (int i = 0; i < GlobalLogs.Length; i++)
        {
            if (ConsistentCutIndices[i] > LastCommittedIndices[i])
            {
                for (int j = LastCommittedIndices[i] + 1; j <= ConsistentCutIndices[i]; j++)
                {
                    Debug.Assert(GlobalLogs[i][j] is not null, $"Batch {i}:{j} is null during collection for global commit.");
                    batchesToCommit[i].Add(GlobalLogs[i][j]);
                }
            }
        }

        return batchesToCommit;
    }


    // ===== Methods To Handle Log Replication ======


    public void ReceivedBatch(Batch batch, bool doAck = true)
    {

        _logger.LogTrace("[ReceivedBatch] Received batch {ReplicaId}:{BatchId} ", batch.SourceReplicaId, batch.BatchId);

        lock (GlobalLogs[batch.SourceReplicaId])
        {
            while (GlobalLogs[batch.SourceReplicaId].Count <= batch.BatchId)
            {
                GlobalLogs[batch.SourceReplicaId].Add(null);
            }

            var temp = GlobalLogs[batch.SourceReplicaId][batch.BatchId];
            if (temp is not null)
            {
                // Batch already exists, ignore the new one
                return;
            }

            GlobalLogs[batch.SourceReplicaId][batch.BatchId] = batch;
        }

        // If I received the PoA before I received the batch
        if (LastPoAIndices[batch.SourceReplicaId] >= batch.BatchId)
        {
            batch.Status = BatchStatus.PoASent;
        }

        if (doAck)
        {
            _logger.LogTrace("[ReceivedBatch] Acknowledging batch {ReplicaId}:{BatchId} ", batch.SourceReplicaId, batch.BatchId);
            _connection.AcknowledgeBatch(batch.SourceReplicaId, batch.BatchId);
        }

    }

    public void ReceivedPoA(int sourceReplicaId, int batchId)
    {
        // because we know that if we received a PoA, then all previous batches are also available
        LastPoAIndices[sourceReplicaId] = Math.Max(LastPoAIndices[sourceReplicaId], batchId);
        // Wake the global-epoch thread in case this advances the consistent cut.
        _globalEpochSignal.Set();
        _logger.LogTrace("[ReceivedPoA] Received PoA for batch {ReplicaId}:{BatchId} , current PoA index: {PoAIndex}", sourceReplicaId, batchId, LastPoAIndices[sourceReplicaId]);

        lock (GlobalLogs[sourceReplicaId])
        {
            // add global log entry until the last available index
            while (GlobalLogs[sourceReplicaId].Count <= batchId)
            {
                GlobalLogs[sourceReplicaId].Add(null);
            }
        }


        // request for batches until the PoA index
        for (int i = LastCommittedIndices[sourceReplicaId] + 1; i <= batchId; i++)
        {
            if (GlobalLogs[sourceReplicaId][i] is null)
            {
                //_connection.RequestBatch(sourceReplicaId, i);
            }
            else
            {
                GlobalLogs[sourceReplicaId][i].Status = BatchStatus.PoASent;
            }
        }

    }

    public void ReceivedBatchRequest(int requestReplicaId, int sourceReplicaId, int batchId)
    {
        Batch batch = null;
        if (GlobalLogs[sourceReplicaId].Count > batchId)
        {
            batch = GlobalLogs[sourceReplicaId][batchId];
        }

        if (batch is not null)
        {
            _connection.SendBatch(requestReplicaId, batch);
            _logger.LogTrace("[ReceivedBatchRequest] Sent batch {sourceReplicaId}:{batchId} to replica {requestReplicaId}", sourceReplicaId, batchId, requestReplicaId);
        }
    }


    /// <summary>
    /// Handler for receiving acknowledgements from other replicas for
    /// batches that I just broadcasted.
    /// </summary>
    /// <param name="fromReplica"></param>
    /// <param name="batchId"></param>        

    private readonly object AckLock = new();
    public void ReceivedAcknowledgement(int formReplica, int sourceReplicaId, int batchId)
    {
        // if it's not my batch, then ignore it
        if (sourceReplicaId != ReplicaId)
        {
            return;
        }

        lock (AckLock)
        {
            var batch = GlobalLogs[ReplicaId][batchId];
            if (batch is null)
            {
                _logger.LogWarning("[ReceivedAcknowledgement] Received acknowledgement for non-existing batch {ReplicaId}:{BatchId} from {source}", sourceReplicaId, batchId, formReplica);
                return;
            }
            if (!ReceivedAcknowledgementCount.TryGetValue(batchId, out var ackSet))
            {
                ackSet = [];
                ReceivedAcknowledgementCount[batchId] = ackSet;
            }
            ackSet.Add(formReplica);


            _logger.LogTrace("[ReceivedAcknowledgement] Received acknowledgement for batch {ReplicaId}:{BatchId} from {source}", sourceReplicaId, batchId, formReplica);


            // do nothing 
            if (batch.Status != BatchStatus.LocalCompleted)
            {
                _logger.LogTrace("[ReceivedAcknowledgement] Batch {ReplicaId}:{BatchId} is not in LocalCompleted status, current status: {Status}", ReplicaId, batchId, batch.Status);
                return;
            }

            int uniqueAckCount = ackSet.Distinct().Count();

            _logger.LogTrace("[ReceivedAcknowledgement] Batch {ReplicaId}:{BatchId} has {UniqueAckCount} unique acknowledgements", ReplicaId, batchId, uniqueAckCount);

            if (uniqueAckCount >= _majority)
            //if (uniqueAckCount >= GlobalLogs.Length) // TODO:
            {
                _logger.LogTrace("[ReceivedAcknowledgement] Batch {ReplicaId}:{BatchId} has received majority acknowledgements, marking it as Available", ReplicaId, batchId);
                batch.Status = BatchStatus.Available;
                ReceivedAcknowledgementCount.TryRemove(batchId, out _);

                if (_config.FastPathCommit && sourceReplicaId == ReplicaId && TxCompleteHandler is not null)
                {
                    bool ru = _config.IsolationLevelType == IsolationLevel.RU;
                    foreach (var tx in batch.Transactions)
                    {
                        bool readOnly = tx.ReadFromSnapshot && tx.WriteSet.IsEmpty;
                        if (readOnly || ru || tx.CrdtFastPathEligible)
                            TxCompleteHandler(tx.Tid);
                    }
                }
            }
            else
            {
                return;
            }

            // If all it's previous batches are available, then send PoA
            for (int i = LastPoAIndices[ReplicaId] + 1; i < GlobalLogs[ReplicaId].Count; i++)
            {
                if (GlobalLogs[ReplicaId][i].Status != BatchStatus.Available)
                {
                    _logger.LogTrace("[ReceivedAcknowledgement] Batch {ReplicaId}:{BatchId} is not Available yet, current status: {Status}", ReplicaId, i, GlobalLogs[ReplicaId][i].Status);
                    return;
                }

                _connection.BroadcastPoA(ReplicaId, i);
                LastPoAIndices[ReplicaId] = i;
                GlobalLogs[ReplicaId][i].Status = BatchStatus.PoASent;
                // Wake the global-epoch thread: we just advanced this replica's PoA frontier.
                _globalEpochSignal.Set();
                _logger.LogTrace("[ReceivedAcknowledgement] Sent PoA for batch {ReplicaId}:{BatchId}", ReplicaId, batchId);
            }
        }



    }

    //======================================== Test Only Method ======================== 
    [Obsolete("This method is for testing purposes only.")]
    public void ManualGlobalCommit(int[] ConsistentCutIndices, int epochId)
    {
        GlobalCommit(ConsistentCutIndices, epochId);
    }

    [Obsolete("This method is for testing purposes only.")]
    public void ManualInitGlobalCommit()
    {
        _connection.RequestGlobalCommit(LastPoAIndices, CurrentEpochId);
        CurrentEpochId++;
    }


    /// <summary>
    /// Decide high-contention mode from a commit's classification counts (valid / stale / conflicted
    /// are the txns that ran full local OCC; NonExecuted ones are excluded). Enter when valid txns are
    /// outnumbered by stale+conflicted ones — local OCC work is mostly wasted. While in HC mode only
    /// the 1-in-HC_PROBE_EVERY probe txns run full OCC (see UseHighContentionPath); exit once a
    /// sufficient probe sample mostly survives global validation.
    /// </summary>
    public static bool NextHiContentionMode(bool current, int valid, int stale, int conflicted)
    {
        if (!current)
            return valid < stale + conflicted;
        int executed = valid + stale + conflicted;
        return executed < HC_MIN_PROBE_SAMPLE || valid * 2 < executed;
    }

    /// <summary>
    /// Route for one incoming transaction: cheap read/write-set probe path (true) or full OCC (false).
    /// In HC mode a 1-in-HC_PROBE_EVERY sample still runs full OCC so the next global commit can
    /// measure whether contention has dropped.
    /// </summary>
    public bool UseHighContentionPath()
    {
        if (!ENABLE_OCC)
            return true;
        if (!HiContentionMode)
            return false;
        return Interlocked.Increment(ref _probeCounter) % HC_PROBE_EVERY != 0;
    }

    //======================================== Local Log Methods ========================
    private readonly Lock CurrentBatchLock = new();
    public void TxComplete(ClientRequest Query, SiloTx tx)
    {
        bool oversize;
        lock (CurrentBatchLock)
        {
            CurrentBatch.Add(Query, tx);
            oversize = CurrentBatch.Size > _config.MaxBatchSize;
            //////_logger.LogTrace("[TxComplete] Added transaction {TransactionId} to current batch {ReplicaId}:{BatchId}", tx.Tid, ReplicaId, CurrentBatchId);
        }

        // Early-wake the local-epoch thread only on the rare overflow case; the interval fallback handles the dominant cadence.
        if (oversize)
        {
            _localEpochSignal.Set();
        }
    }

    /// <summary>
    /// Filling the current batch
    /// </summary>
    private void LocalBatchComplete()
    {
        int bid;
        int txCount;
        lock (CurrentBatchLock)
        {
            bid = CurrentBatchId;
            txCount = CurrentBatch.Transactions.Count;
            CurrentBatch.Status = BatchStatus.LocalCompleted;
            GlobalLogs[ReplicaId].Add(CurrentBatch);

            _connection.BroadcastBatch(CurrentBatch);

            CurrentBatchId++;
            CurrentBatch = new Batch(CurrentBatchId, ReplicaId);
        }

        _logger.LogTrace("[LocalBatchComplete] Broadcasted batch {ReplicaId}:{BatchId} with {TransactionCount} transactions", ReplicaId, bid, txCount);
        // immediately acknowledge the batch as self 
        ReceivedAcknowledgement(ReplicaId, ReplicaId, bid);
    }

    //======================================== Test Only Method ======================== 
    [Obsolete("This method is for testing purposes only.")]
    public void ManualBatchComplete()
    {
        LocalBatchComplete();
    }


    // Deterministic total order for applying an overlapping valid set (RC/RU): by (position in
    // replicaPriority, tid), the same order used by DeterministicExecutor, so overlapping
    // last-writer-wins is convergent across all replicas.
    // replicaPriority is an ordered list of replicaIds (first element = highest priority).
    public static List<TransactionRecord> OrderValidForApply(
        List<(int replica, TransactionRecord rec)> valid, int[] replicaPriority)
    {
        var copy = new List<(int replica, TransactionRecord rec)>(valid);
        copy.Sort((a, b) =>
        {
            // Use the tuple's replica (the batch's SourceReplicaId), not rec.SourceReplicaId:
            // under RU, FindConflicts short-circuits before chain construction, so the record's
            // SourceReplicaId is never assigned (stays 0). The tuple carries the true replica.
            int pa = Array.IndexOf(replicaPriority, a.replica);
            int pb = Array.IndexOf(replicaPriority, b.replica);
            if (pa != pb) return pa.CompareTo(pb);
            return a.rec.Tid.CompareTo(b.rec.Tid);
        });
        return copy.ConvertAll(t => t.rec);
    }

    //======================================== Garbage Collect ========================

    public void SetClusterEpochInfo(int replicaId, int epochID)
    {

        ClusterEpoch[replicaId] = Math.Max(ClusterEpoch[replicaId], epochID);
        //_logger.LogTrace("[SetClusterEpochInfo] Received cluster epoch info from replica {ReplicaId}: epoch {EpochId}. Current cluster epochs: {ClusterEpochs}", replicaId, epochID, string.Join(", ", ClusterEpoch));
    }

    int _lastGarbageCollectEpoch = 0;
    public void GarbageCollect()
    {
        int MostBehindEpoch = ClusterEpoch.Min();
        if (MostBehindEpoch > _lastGarbageCollectEpoch && MostBehindEpoch > 0)
        {
            // Fetch only the two cuts we need instead of deep-copying the whole log twice per GC tick.
            if (!RaftNode.TryGetCut(_lastGarbageCollectEpoch, out var lastGCIndices) ||
                !RaftNode.TryGetCut(MostBehindEpoch, out var commitToIndices))
            {
                return;
            }
            // set all log from _lastGarbageCollectEpoch to MostBehindEpoch to null
            for (int i = 0; i < GlobalLogs.Length; i++)
            {
                for (int j = lastGCIndices[i] + 1; j <= commitToIndices[i]; j++)
                {
                    if (GlobalLogs[i][j] is not null)
                    {
                        GlobalLogs[i][j] = null;
                    }
                }
            }
            _lastGarbageCollectEpoch = MostBehindEpoch;
            _logger.LogTrace("[GarbageCollect] Garbage collected logs from epoch {StartEpoch} to {EndEpoch}", _lastGarbageCollectEpoch + 1, MostBehindEpoch);
        }
    }

}



