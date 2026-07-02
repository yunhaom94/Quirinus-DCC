using System;
using System.Threading;
using System.Threading.Tasks;

namespace Minerva.Client;

#pragma warning disable DOTNEXT001
// Closed-loop runner: spawns (clients x servers) worker threads, each looping
// send -> await response -> send next. Throughput emerges from concurrency x latency.
public class BenchmarkRunner : BenchmarkRunnerBase
{
    public BenchmarkRunner(BenchmarkConfig config, string[] serverAddresses, IBenchmarkWorkload workload)
        : base(config, serverAddresses, workload, config.Clients * serverAddresses.Length)
    {
    }

    private volatile bool _benchmarkRunning = false;

    public override BenchmarkResult RunBenchmark()
    {
        if (_config.Duration == 0)
            return _result;

        Console.WriteLine("Starting benchmark with {0} clients per server for {1} seconds", _config.Clients, _config.Duration);

        CancellationTokenSource runningCts = new();

        for (int i = 0; i < _config.Clients * _serverAddresses.Length; i++)
        {
            int threadId = i;
            Client client = _workerClients[threadId];
            Thread clientThread = new Thread(() => BenchmarkWorker(threadId, client, runningCts.Token))
            {
                Name = $"BenchmarkClient-{threadId}"
            };
            _clientThreads.Add(clientThread);
        }

        var startTime = DateTime.Now;
        var endTime = startTime.AddSeconds(_config.Duration);
        _benchmarkRunning = true;
        Parallel.ForEach(_clientThreads, thread => thread.Start());

        while (DateTime.Now < endTime)
        {
            Thread.Sleep(500);
            Console.Write("\rTime remaining: {0} seconds", (int)(endTime - DateTime.Now).TotalSeconds);
        }

        _benchmarkRunning = false;

        foreach (Thread thread in _clientThreads)
            thread.Join();

        Thread.Sleep(2000); // Wait a bit for any final transactions to complete
        runningCts.Cancel();

        Dispose();

        return _result;
    }

    private async void BenchmarkWorker(int threadId, Client client, CancellationToken cancellationToken)
    {
        if (client == null)
        {
            Console.WriteLine("Thread {0}: No server connection available", threadId);
            return;
        }

        while (_benchmarkRunning)
        {
            if (_workload.GetNextQuery(out var query))
            {
                var res = await client.SendTransaction(query, _result);
                if (res is null)
                    return; // connection lost
            }
            else
            {
                break;
            }
        }
    }
}
