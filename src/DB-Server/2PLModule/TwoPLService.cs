using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.TwoPLModule;

/// <summary>
/// Exception thrown when a transaction is wounded by a higher-priority (older) transaction.
/// The query handler catches this, aborts+releases, backs off, and retries.
/// </summary>
public class WoundedException : Exception
{
    // Carries the wounded transaction so the query handler can release its locks. Critical:
    // plan.Execute() throws this from deep inside the txn, so the handler's `tx = plan.Execute()`
    // assignment never runs and its local `tx` stays null — without this reference the wounded
    // txn would never be aborted and its locks would leak (ghost locks → cluster-wide deadlock).
    public TwoPLTransaction Transaction { get; }

    public WoundedException(string message) : base(message) { }
    public WoundedException(string message, TwoPLTransaction transaction) : base(message)
    {
        Transaction = transaction;
    }
}

// Known limitations of the 2PL module (intentional baseline trade-offs):
// (a) Sync-over-async lock waits: AcquireLockWithRetry blocks a ThreadPool thread per
//     in-flight lock wait (GetAwaiter().GetResult()). Can convoy under very high closed-loop
//     concurrency. A true fix requires making IExecutionPlan.Execute async throughout.
// (b) Cross-node read may briefly lag: async write propagation means a reader on a peer
//     node can transiently see a stale value in the window before the Unlock-with-writes
//     message is processed (the lock prevents concurrent conflicting reads, but a read that
//     was denied and later retried after release sees the committed value correctly).
// (c) GetCustomerByLastName uses a coarse name-range lock (LockKey.CustomerLastName) rather
//     than fine-grained per-customer locks; this can serialise more transactions than necessary
//     for workloads with many customers sharing a surname.

/// <summary>
/// TwoPL Service — mirrors MinervaService.
///
/// Wires all 2PL components and exposes the same Init/StartInterface/StopInterface
/// lifecycle as MinervaService. Uses the shared Server, ProtoClientInterface, and
/// Cluster/ServerSender layers for both client and inter-node communication.
/// </summary>
public class TwoPLService : IDisposable
{
    private readonly MinervaConfig _config;
    private readonly PersistentStorage _persistDb;
    private readonly Cluster _cluster;
    private readonly TwoPLLockCoordinator _lockCoordinator;
    private readonly TwoPLTransactionManager _txManager;
    private readonly TwoPLQueryHandler _queryHandler;
    private readonly Server _server;
    private readonly ProtoClientInterface _clientInterface;

    public IDBInterface Interface { get; private set; }
    public bool Running { get; private set; } = false;

    // Test-only accessors: allow integration tests to drive transactions directly
    // without going through the parser, enabling true atomic RMW without parse-time value binding.
    public TwoPLTransactionManager TxManager => _txManager;
    public PersistentStorage PersistDb => _persistDb;

    private readonly CancellationTokenSource _globalCts = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public TwoPLService(MinervaConfig config, NodeInfo[] nodes)
    {
        _config = config;
        _cluster = Cluster.CreateFromConfig(nodes, _globalCts.Token);

        _persistDb = new PersistentStorage();
        if (!string.IsNullOrEmpty(_config.ReadStorage))
        {
            _persistDb.LoadStorageFromDisk(_config.ReadStorage, _config.DatabaseToLoad).Wait();
            _logger.LogInformation("2PL: Loaded storage from {Path}", _config.ReadStorage);
        }

        int selfId = _cluster.SelfNode.Id;
        int[] priority = _config.ReplicaPriority;

        _lockCoordinator = new TwoPLLockCoordinator(selfId, priority, _cluster, _persistDb);
        _txManager = new TwoPLTransactionManager(selfId, priority, _persistDb, _lockCoordinator);

        var queryParser = new BenchmarkQueryParser();
        _queryHandler = new TwoPLQueryHandler(queryParser, _txManager, _persistDb);

        _clientInterface = ProtoClientInterface.GetInstance(_queryHandler);
        _server = new Server(_cluster.SelfNode.Port, null, _clientInterface, _lockCoordinator);
    }

    public void Init()
    {
        _server.Start();
        Thread.Sleep(500);
        _cluster.Initialize();

        _logger.LogInformation("TwoPLService initialized, node id: {NodeId}, host: {Host}, port: {Port}",
            _cluster.SelfNode.Id, _cluster.SelfNode.Address, _cluster.SelfNode.Port);
    }

    public void StartInterface(InterfaceType interfaceType = InterfaceType.TCP)
    {
        Interface = interfaceType switch
        {
            InterfaceType.TCP => _clientInterface,
            InterfaceType.Test => new TwoPLTestInterface(_queryHandler),
            _ => throw new ArgumentOutOfRangeException(nameof(interfaceType), interfaceType, "2PL supports TCP and Test interfaces"),
        };

        _logger.LogInformation("Starting 2PL interface ({Type})...", interfaceType);
        Running = true;
        Interface.Start();
        _logger.LogInformation("2PL interface stopped");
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
        _lockCoordinator.Dispose();
        _cluster.Dispose();
        GC.SuppressFinalize(this);
    }
}

// ──────────────── Test Interface ────────────────

/// <summary>
/// Test interface for 2PL — for unit/integration testing without TCP.
/// </summary>
public class TwoPLTestInterface : IDBInterface
{
    private readonly TwoPLQueryHandler _queryHandler;
    private volatile bool _running = true;

    public TwoPLTestInterface(TwoPLQueryHandler queryHandler)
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
            return new TxResult { SeqId = query.SeqId, Executed = true, TxResultStr = $"2PL Executed: {exec}" };
        }

        var (executed, result) = await _queryHandler.ReceivedQuery(query);
        return new TxResult { SeqId = query.SeqId, Executed = executed, TxResultStr = result };
    }
}
