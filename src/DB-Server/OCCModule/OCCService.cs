using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.OCCModule;

/// <summary>
/// OCC Service — mirrors TwoPLService.
///
/// Wires all OCC components and exposes the same Init/StartInterface/StopInterface
/// lifecycle as TwoPLService. Uses the shared Server, ProtoClientInterface, and
/// Cluster/ServerSender layers for both client and inter-node communication.
/// </summary>
public class OCCService : IDisposable
{
    private readonly MinervaConfig _config;
    private readonly PersistentStorage _persistDb;
    private readonly Cluster _cluster;
    private readonly OCCCoordinator _coordinator;
    private readonly OCCTransactionManager _txManager;
    private readonly OCCQueryHandler _queryHandler;
    private readonly Server _server;
    private readonly ProtoClientInterface _clientInterface;

    public IDBInterface Interface { get; private set; }
    public bool Running { get; private set; } = false;

    // Test-only accessors: allow integration tests to drive transactions directly
    // without going through the parser.
    public OCCTransactionManager TxManager => _txManager;
    public PersistentStorage PersistDb => _persistDb;
    public OCCCoordinator Coordinator => _coordinator;

    private readonly CancellationTokenSource _globalCts = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public OCCService(MinervaConfig config, NodeInfo[] nodes)
    {
        _config = config;
        _cluster = Cluster.CreateFromConfig(nodes, _globalCts.Token);

        _persistDb = new PersistentStorage();
        if (!string.IsNullOrEmpty(_config.ReadStorage))
        {
            _persistDb.LoadStorageFromDisk(_config.ReadStorage, _config.DatabaseToLoad).Wait();
            _logger.LogInformation("OCC: Loaded storage from {Path}", _config.ReadStorage);
        }

        int selfId = _cluster.SelfNode.Id;

        _coordinator = new OCCCoordinator(selfId, _cluster, _persistDb);
        _txManager = new OCCTransactionManager(selfId, _persistDb, _coordinator);

        var queryParser = new BenchmarkQueryParser();
        _queryHandler = new OCCQueryHandler(queryParser, _txManager, _persistDb);

        _clientInterface = ProtoClientInterface.GetInstance(_queryHandler);
        _server = new Server(_cluster.SelfNode.Port, null, _clientInterface, occCoordinator: _coordinator);
    }

    public void Init()
    {
        _server.Start();
        Thread.Sleep(500);
        _cluster.Initialize();

        _logger.LogInformation("OCCService initialized, node id: {NodeId}, host: {Host}, port: {Port}",
            _cluster.SelfNode.Id, _cluster.SelfNode.Address, _cluster.SelfNode.Port);
    }

    public void StartInterface(InterfaceType interfaceType = InterfaceType.TCP)
    {
        Interface = interfaceType switch
        {
            InterfaceType.TCP => _clientInterface,
            InterfaceType.Test => new OCCTestInterface(_queryHandler),
            _ => throw new ArgumentOutOfRangeException(nameof(interfaceType), interfaceType, "OCC supports TCP and Test interfaces"),
        };

        _logger.LogInformation("Starting OCC interface ({Type})...", interfaceType);
        Running = true;
        Interface.Start();
        _logger.LogInformation("OCC interface stopped");
        _logger.LogWarning("Final stats:\n{Stats}", Stats.GetStats());
    }

    public void StopInterface()
    {
        Interface?.Stop();
        Running = false;
    }

    public void Dispose()
    {
        _globalCts.Cancel();
        _coordinator.Dispose();
        _cluster.Dispose();
        GC.SuppressFinalize(this);
    }
}

// ──────────────── Test Interface ────────────────

/// <summary>
/// Test interface for OCC — for unit/integration testing without TCP.
/// </summary>
public class OCCTestInterface : IDBInterface
{
    private readonly OCCQueryHandler _queryHandler;
    private volatile bool _running = true;

    public OCCTestInterface(OCCQueryHandler queryHandler)
    {
        _queryHandler = queryHandler ?? throw new ArgumentNullException(nameof(queryHandler));
    }

    public void Start()
    {
        while (_running)
            Thread.Sleep(500);
    }

    public void Stop() => _running = false;

    public async Task<TxResult> NewQuery(ClientRequest query)
    {
        if (query.Type == QueryType.Stop)
        {
            Stop();
            return new TxResult { SeqId = query.SeqId, Executed = true, TxResultStr = "Server Stopped" };
        }
        if (query.Type == QueryType.Stats)
        {
            var (exec, _) = _queryHandler.GetStats();
            return new TxResult { SeqId = query.SeqId, Executed = true, TxResultStr = $"OCC Executed: {exec}" };
        }

        var (executed, result) = await _queryHandler.ReceivedQuery(query);
        return new TxResult { SeqId = query.SeqId, Executed = executed, TxResultStr = result };
    }
}
