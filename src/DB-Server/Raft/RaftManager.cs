using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using DotNext.IO;
using DotNext.IO.Log;
using DotNext.Net.Cluster.Consensus.Raft;
using DotNext.Net.Cluster.Consensus.Raft.Membership;
using DotNext.Net.Cluster.Consensus.Raft.StateMachine;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Network;

[assembly: Experimental("DOTNEXT001")]
namespace Minerva.DB_Server.Raft;


public class RaftManager
{

    private RaftCluster _cluster;
    private ListLogStateMachine _stateMachine;
    private WriteAheadLog _writeAheadLog;
    private string _walStoragePath;

    public event Action<RaftClusterMember> OnLeaderChanged;
    public bool IsCurrentNodeLeader { get; private set; } = false;

    /// <summary>
    /// Fired when the Raft state machine applies a new entry.
    /// Used by GlobalLogManager.CommitHandlerThread to wake up exactly when there's something to commit.
    /// </summary>
    public event Action OnEntryApplied
    {
        add => _stateMachine.OnEntryApplied += value;
        remove => _stateMachine.OnEntryApplied -= value;
    }

    private readonly CancellationTokenSource _cts = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();
    
    public List<List<int>> LogNonRaft
    {
        [Obsolete("Test only method")]
        get;
        private set;
    }

    public RaftManager(Node[] nodes)
    {

        Node selfNode = null;
        foreach (var node in nodes)
        {
            if (node.IsSelfNode)
            {
                selfNode = node;
                break;
            }
        }

        LogNonRaft = [];

        _walStoragePath = $"./raft_node_{selfNode.Port}_wal";

        if (Directory.Exists(_walStoragePath))
        {
            Directory.Delete(_walStoragePath, recursive: true);
            Directory.CreateDirectory(_walStoragePath);
        }


        var config = new RaftCluster.TcpConfiguration(new IPEndPoint(IPAddress.Parse(selfNode.Address), selfNode.Port + Consts.Network.RAFT_PORT_OFFSET))
        {
            RequestTimeout = TimeSpan.FromMilliseconds(500), // note, dotnext replication blocks for all followers for the request timeout duration, then check for quorum. So the request timeout should be set to a relatively small value to avoid long blocking when a follower is down. If the RTT is large, we need to increase the request timeout accordingly.
            LowerElectionTimeout = 3000,
            UpperElectionTimeout = 5000,
            TransmissionBlockSize = 4096,
            ColdStart = false,
        };

        var builder = config.UseInMemoryConfigurationStorage().CreateActiveConfigurationBuilder();

        foreach (var node in nodes)
        {
            builder.Add(new IPEndPoint(IPAddress.Parse(node.Address), node.Port + Consts.Network.RAFT_PORT_OFFSET));
        }
        builder.Build();

        _cluster = new RaftCluster(config);
        _cluster.LeaderChanged += async (cluster, leader) =>
        {
            _logger.LogInformation("Raft leader changed event fired. Leader: {Leader}", leader?.EndPoint);

            if (leader == null)
            {
                _logger.LogInformation("Leader is null, waiting for new leader election...");
                IsCurrentNodeLeader = false;
                try
                {
                    leader = await _cluster.WaitForLeaderAsync(new TimeSpan(0, 0, 10), _cts.Token);
                    _logger.LogInformation("New leader elected: {Leader}", leader?.EndPoint);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to wait for new leader");
                    return;
                }
            }

            if (leader?.EndPoint != null && leader.EndPoint.Equals(_cluster.LocalMemberAddress))
            {
                IsCurrentNodeLeader = true;
            }
            else
            {
                IsCurrentNodeLeader = false;
            }
            OnLeaderChanged.Invoke(leader);

        };


        _stateMachine = new ListLogStateMachine();
        var walOptions = new WriteAheadLog.Options { Location = _walStoragePath };
        _writeAheadLog = new WriteAheadLog(walOptions, _stateMachine);
        _cluster.AuditTrail = _writeAheadLog;
    }


    public async Task Init()
    {
        await _cluster.StartAsync(_cts.Token);
        _cluster.Readiness.Wait();

        _cluster.WaitForLeaderAsync(new TimeSpan(0, 0, 10), _cts.Token).Wait();

        IsCurrentNodeLeader = _cluster.Leader.EndPoint.Equals(_cluster.LocalMemberAddress);

        _logger.LogInformation("[RaftManager] Raft cluster is ready. Current node: {NodeId}, leader: {Leader}", _cluster.LocalMemberAddress, _cluster.Leader.EndPoint);
    }

    public async Task LeaderReplicate(List<int> indices, int epochId)
    {
        if (!IsCurrentNodeLeader)
        {
            _logger.LogWarning("Current node is not the leader, cannot replicate");
            return;
        }

        var entry = new ListLogEntry
        {
            Values = [.. indices],
            Term = _cluster.Term
        };
        var result = await _cluster.ReplicateAsync(entry, _cts.Token);

        if (!result)
        {
            throw new InvalidOperationException($"Leader replication failed for epoch {epochId} with indices {string.Join(", ", indices)}");
        }
    }


    public async Task<IReadOnlyList<IReadOnlyList<int>>> GetLog()
    {
        return _stateMachine.Invoke();
    }

    /// <summary>
    /// Number of committed consistent cuts applied so far. O(1) — use this instead of
    /// <c>GetLog().Result.Count</c> to avoid deep-copying the whole (growing) log.
    /// </summary>
    public int LogCount => _stateMachine.Count;

    /// <summary>
    /// Fetches the consistent cut at the given epoch index without copying the whole log.
    /// Returns false if the index is not yet applied.
    /// </summary>
    public bool TryGetCut(int index, out int[] cut) => _stateMachine.TryGet(index, out cut);

    public void Dispose()
    {
        _ = _cluster.StopAsync(CancellationToken.None);
        _cts.Cancel();
        _cluster.Dispose();
        if (Directory.Exists(_walStoragePath))
        {
            Directory.Delete(_walStoragePath, recursive: true);
            Directory.CreateDirectory(_walStoragePath);
        }
    }
}