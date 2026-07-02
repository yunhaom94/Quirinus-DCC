using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;

namespace Minerva.Client;

#pragma warning disable DOTNEXT001
public abstract class BenchmarkRunnerBase
{
    protected readonly IBenchmarkWorkload _workload;
    protected readonly string[] _serverAddresses;
    protected readonly BenchmarkConfig _config;
    protected readonly BenchmarkResult _result;
    protected readonly List<Thread> _clientThreads;
    protected readonly List<Client> _workerClients;

    private readonly int _connectionCount;
    private readonly int _postConnectWaitMs;

    protected BenchmarkRunnerBase(
        BenchmarkConfig config,
        string[] serverAddresses,
        IBenchmarkWorkload workload,
        int connectionCount,
        int postConnectWaitMs = 10000)
    {
        Console.WriteLine("Configuring benchmark: {0}", config);

        _config = config;
        _serverAddresses = serverAddresses;
        _workload = workload;
        _result = new BenchmarkResult();
        _clientThreads = new List<Thread>();
        _workerClients = new List<Client>();
        _connectionCount = connectionCount;
        _postConnectWaitMs = postConnectWaitMs;

        InitializeClients();
    }

    private void InitializeClients()
    {
        int totalClients = _connectionCount;
        Console.WriteLine("Initializing {0} client threads with round-robin server assignment", totalClients);

        if (totalClients == 0)
        {
            Console.WriteLine("No clients were configured");
            return;
        }

        var connectionTasks = new Task[totalClients];
        var clients = new Client[totalClients];

        for (int threadId = 0; threadId < totalClients; threadId++)
        {
            string serverAddr = _serverAddresses[threadId % _serverAddresses.Length];
            var parts = serverAddr.Split(':');
            string host = parts[0];
            int port = int.Parse(parts[1]);

            var client = new Client(host, port);
            clients[threadId] = client;

            connectionTasks[threadId] = ConnectClientAsync(threadId, serverAddr, client);
        }

        Task.WhenAll(connectionTasks).Wait();

        _workerClients.Clear();
        _workerClients.AddRange(clients);

        async Task ConnectClientAsync(int threadId, string serverAddr, Client client)
        {
            try
            {
                await client.ConnectAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                Console.WriteLine("Thread {0}: Failed to connect to server {1}: {2}", threadId, serverAddr, ex.Message);
                client.Dispose();
                clients[threadId] = null;
            }
        }

        if (_postConnectWaitMs > 0)
            Thread.Sleep(_postConnectWaitMs); // Wait a bit for servers to be ready
        Console.WriteLine("Client initialization complete");
    }

    public void LoadDatabase()
    {
        Console.WriteLine("Loading databases");

        int loadWorkers = Math.Min(_workerClients.Count, _serverAddresses.Length * 5);
        for (int i = 0; i < loadWorkers; i++)
        {
            int threadId = i;
            Client client = _workerClients[threadId];
            Thread clientThread = new Thread(() => LoadDatabaseWorker(threadId, client))
            {
                Name = $"LoadClient-{threadId}"
            };
            _clientThreads.Add(clientThread);
            clientThread.Start();
        }

        foreach (Thread thread in _clientThreads)
            thread.Join();

        Console.WriteLine("\nLoad Complete. Total load transactions: {0}", _result.LoadTx);

        _clientThreads.Clear();
    }

    private void LoadDatabaseWorker(int threadId, Client client)
    {
        if (client == null)
        {
            Console.WriteLine("Thread {0}: No server connection available", threadId);
            return;
        }

        var lastPrintTime = DateTime.Now;
        while (!_workload.IsLoadComplete)
        {
            if (_workload.GetNextLoadDataQuery(out var query))
            {
                try
                {
                    client.SendTransaction(query, _result).Wait();

                    if (threadId == 0)
                    {
                        if ((DateTime.Now - lastPrintTime).TotalSeconds >= 1)
                        {
                            Console.Write("\rLoad progress: {0:P2}", _workload.Progress);
                            lastPrintTime = DateTime.Now;
                        }
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine("Thread {0}: Load transaction failed: {1}", threadId, ex.Message);
                }
            }
            else
            {
                break;
            }
        }
    }

    public abstract BenchmarkResult RunBenchmark();

    protected async Task GetStats()
    {
        int numServersToQuery = Math.Min(_serverAddresses.Length, _workerClients.Count);
        Console.WriteLine("Getting stats from {0} servers:", numServersToQuery);

        for (int i = 0; i < numServersToQuery; i++)
        {
            Client statsClient = _workerClients[i];
            if (statsClient != null)
            {
                try
                {
                    TxInfo req = new() { Query = new ClientRequest() { Type = QueryType.Stats } };
                    var res = await statsClient.SendTransaction(req, _result);
                    Console.WriteLine("Server {0} stats: {1}", _serverAddresses[i], res.Result.TxResultStr);
                }
                catch (Exception ex)
                {
                    Console.WriteLine("Failed to get stats from server {0}: {1} {2}", _serverAddresses[i], ex.Message, ex.StackTrace);
                }
            }
            else
            {
                Console.WriteLine("No client available for server {0}", _serverAddresses[i]);
            }
        }
    }

    public async Task SaveDatabase()
    {
        int numServersToQuery = Math.Min(_serverAddresses.Length, _workerClients.Count);
        Console.WriteLine("Saving database for {0} servers:", numServersToQuery);

        for (int i = 0; i < numServersToQuery; i++)
        {
            Client statsClient = _workerClients[i];
            if (statsClient != null)
            {
                try
                {
                    TxInfo req = new() { Query = new ClientRequest() { Type = QueryType.SaveState } };
                    var res = await statsClient.SendTransaction(req, _result, 3600);
                    if (!res.Result.Executed)
                        throw new Exception("Save state command failed: " + res.Result.TxResultStr);
                }
                catch (Exception ex)
                {
                    Console.WriteLine("Failed to save state at server {0}: {1} {2}", _serverAddresses[i], ex.Message, ex.StackTrace);
                }
            }
            else
            {
                Console.WriteLine("No client available for server {0}", _serverAddresses[i]);
            }
        }

        if (_workload is YCSB saveWorkload)
        {
            saveWorkload.SaveKeys();
            Console.WriteLine("YCSB keys saved");
        }
    }

    public void Dispose()
    {
        Console.WriteLine("Closing Servers");
        for (int i = 0; i < Math.Min(_serverAddresses.Length, _workerClients.Count); i++)
        {
            Client stopClient = _workerClients[i];
            if (stopClient == null) continue;
            ClientRequest request = new() { Type = QueryType.Stop };
            stopClient.SendMessageAsync(request);
        }

        for (int i = 0; i < _workerClients.Count; i++)
        {
            if (_workerClients[i] != null)
            {
                try
                {
                    _workerClients[i].Dispose();
                }
                catch (Exception ex)
                {
                    Console.WriteLine("Thread {0}: Error disposing client: {1}", i, ex.Message);
                }
            }
        }

        _workerClients.Clear();
        Console.WriteLine("All client connections disposed");
    }
}
