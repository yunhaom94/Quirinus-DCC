using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Minerva.DB_server.Interface;
using Minerva.DB_Server.Benchmarks.TPCC;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.MinervaLog;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Raft;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server;

public enum InterfaceType
{
    CLI,
    TCP,
    Test
}


public class MinervaService : IDisposable
{
    private MinervaConfig _config;
    private PersistentStorage _persistedDb;
    private readonly Minerva.DB_Server.CRDT.CRDTCounterStore _crdtCounterStore = new();
    private IQueryParser _queryParser;
    private SpeculativeTxExecutor _minervaTxOCCExecutor;
    private DeterministicExecutor _deterministicExecutor;
    private Cluster _cluster;
    private ILogConnections _logConnections;
    private GlobalLogManager _logManager;
    private LogReceiveRequestHandler _logReceiveHandler;
    private ProtoClientInterface _clientInterface;
    private Server _server;
    private RaftManager _raftManager;
    private IQueryHandler _queryHandler;
    public IDBInterface Interface { get; private set; }

    private readonly CancellationTokenSource _globalCts = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public bool Running { get; private set; } = false;


    public MinervaService(MinervaConfig config, NodeInfo[] nodes)
    {
        _config = config;
        _cluster = Cluster.CreateFromConfig(nodes, _globalCts.Token);
        if (_config.ReplicaPriority.Length != _cluster.Nodes.Length)
        {
            throw new ArgumentException("ReplicaPriority length must match the number of nodes in the cluster.");
        }

        if (_config.UseCRDT && _config.IsolationLevelType != IsolationLevel.SER)
        {
            throw new ArgumentException("CRDT mode (UseCRDT) is only supported under SER isolation.");
        }

        _persistedDb = new PersistentStorage();

        if (!string.IsNullOrEmpty(_config.ReadStorage))
        {
            _persistedDb.LoadStorageFromDisk(_config.ReadStorage, _config.DatabaseToLoad).Wait();
            _logger.LogInformation("Loaded storage from {Path}", _config.ReadStorage);
        }


        _queryParser = _config.UseCRDT
            ? new Minerva.DB_Server.CRDT.CRDTBenchmarkQueryParser(
                new Minerva.DB_Server.CRDT.OrderIdAllocator(_cluster.SelfNode.Id, _config.ReplicaPriority.Length),
                _crdtCounterStore)
            : new BenchmarkQueryParser();

        _minervaTxOCCExecutor = new(_queryParser, _persistedDb, _config.IsolationLevelType,
            _config.SerReordering, _config.ReadOnlyAutoDetect, _config.UseCRDT);
        _deterministicExecutor = new(_queryParser, _persistedDb, _cluster.SelfNode.Id, _config.IsolationLevelType);

        _raftManager = new RaftManager(_cluster.Nodes);
        _logConnections = new LogConnections(_cluster);

        _logManager = new GlobalLogManager(config, _cluster, _persistedDb, _minervaTxOCCExecutor,
            _deterministicExecutor, _logConnections, _raftManager,
            _config.UseCRDT ? _crdtCounterStore : null);

        _queryHandler = new QueryHandler(_minervaTxOCCExecutor, _logManager, _persistedDb);
        // var serialExecutor = new TestSerialExecutor(_queryParser, _persistedDb);
        // _queryHandler = new TestLocalQueryHandler(serialExecutor, _persistedDb);

        _logReceiveHandler = new LogReceiveRequestHandler(_logManager);
        _clientInterface = ProtoClientInterface.GetInstance(_queryHandler);

        _server = new Server(_cluster.SelfNode.Port, _logReceiveHandler, _clientInterface);


        _logManager.TxCompleteHandler = _queryHandler.NotifyTransactionCommitted;

        //MessageTypeResolver.ProtoBufPrepareSerializer();
        //BandwidthMonitorGlobal.Instance = new BandwidthMonitor(); 
    }

    
    public void Init()
    {
        _server.Start();
        Thread.Sleep(1000);
        _cluster.Initialize();
        if (!_cluster.IsInitialized())
        {
            throw new InvalidOperationException("Cluster initialization failed - not all nodes connected");
        }
        
        _raftManager.Init().Wait();
        Thread.Sleep(1000); // give some time for the raft node to stabilize
        _logManager.Configure(_raftManager.IsCurrentNodeLeader);
        _logManager.RunTicker();

        _logger.LogInformation("MinervaService initialized, current node id: {NodeId}, host: {Host}, port: {Port}, leader: {IsLeader}",
            _cluster.SelfNode.Id, _cluster.SelfNode.Address, _cluster.SelfNode.Port, _logManager.IsCoordinator);


        // var loader = new TPCCLoader(_queryHandler, 10);
        // loader.LoadAsync().Wait();

        // var exp = new TPCCExperiments(_queryHandler, 10, 500, TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(0));
        // exp.RunAsync(loadDatabase: false).Wait();
    }

    public void StartInterface(InterfaceType interfaceType = InterfaceType.CLI)
    {
        Interface = interfaceType switch
        {
            InterfaceType.CLI => CLIInterface.GetInstance(_queryHandler),
            InterfaceType.TCP => _clientInterface,
            InterfaceType.Test => TestInterface.GetInstance(_queryHandler),
            _ => throw new ArgumentOutOfRangeException(nameof(interfaceType), interfaceType, null),
        };
        _logger.LogInformation("Starting Minerva interface...");
        Running = true;
        //Stats.StartThroughputReporting();
        Interface.Start();
        _logger.LogInformation("Minerva interface stopped");
        //Stats.StopThroughputReporting();
        _logger.LogWarning("Final stats:\n{Stats}", Stats.GetStats());
    }

    public void StopInterface()
    {
        if (Interface == null)
        {
            _logger.LogWarning("Interface is not running.");
            return;
        }

        Interface.Stop();
    }

    public Dictionary<string, string> ServiceStatus()
    {
        return new Dictionary<string, string>
        {
            { "NodeId", _cluster.SelfNode.Id.ToString() },
            { "Host", _cluster.SelfNode.Address },
            { "Port", _cluster.SelfNode.Port.ToString() },
            { "Coordinator", _logManager.IsCoordinator ? "Yes" : "No" },
            { "EpochId", _logManager.CurrentEpochId.ToString() },
        };
    }


    //======================================== Test Only Method ========================
    [Obsolete("This method is for testing purposes only.")]
    public GlobalLogManager GetLogManager() => _logManager;

    [Obsolete("This method is for testing purposes only.")]
    public PersistentStorage GetPersistentStorage() => _persistedDb;

    [Obsolete("This method is for testing purposes only.")]
    public Minerva.DB_Server.CRDT.CRDTCounterStore GetCrdtCounterStore() => _crdtCounterStore;

    public void Dispose()
    {   _globalCts.Cancel();
        _logManager.Stop();

        Thread.Sleep(500);

        _cluster.Dispose();
        _server.Stop();
        _raftManager.Dispose();
        _globalCts.Dispose();

        GC.SuppressFinalize(this);
        _logger.LogInformation("MinervaService stopped");
        Running = false;
    }


}