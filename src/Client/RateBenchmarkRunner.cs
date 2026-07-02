using System;
using System.Linq;
using System.Threading;

namespace Minerva.Client;

#pragma warning disable DOTNEXT001
// Open-loop runner: dispatches transactions on an even schedule at a target aggregate
// rate (txn_s) across a fixed connection pool, regardless of completion. In-flight grows
// freely under overload; each response is recorded on a continuation.
public sealed class RateBenchmarkRunner : BenchmarkRunnerBase
{
    private const int CONNECTIONS_PER_SERVER = 8;

    public RateBenchmarkRunner(
        BenchmarkConfig config,
        string[] serverAddresses,
        IBenchmarkWorkload workload,
        int postConnectWaitMs = 10000)
        : base(config, serverAddresses, workload, CONNECTIONS_PER_SERVER * serverAddresses.Length, postConnectWaitMs)
    {
    }

    public override BenchmarkResult RunBenchmark()
    {
        if (_config.Duration == 0 || _config.TxnPerSec == 0)
            return _result;

        Console.WriteLine("Starting rate benchmark: {0} txn/s (aggregate) for {1} seconds",
            _config.TxnPerSec, _config.Duration);

        var connections = _workerClients.Where(c => c != null).ToArray();
        if (connections.Length == 0)
        {
            Console.WriteLine("No server connections available");
            return _result;
        }

        var pacer = new RatePacer(_config.TxnPerSec);
        using var durationCts = new CancellationTokenSource(TimeSpan.FromSeconds(_config.Duration));

        int rr = 0;
        var startTime = DateTime.Now;

        var pacerThread = new Thread(() =>
        {
            pacer.Run(() =>
            {
                if (!_workload.GetNextQuery(out var query))
                {
                    durationCts.Cancel();
                    return;
                }
                // unsigned modulo so the index stays valid even if rr overflows
                Client client = connections[(int)((uint)rr++ % (uint)connections.Length)];
                client.SendTransactionFireAndForget(query, _result);
            }, durationCts.Token);
        })
        {
            Name = "RatePacer"
        };

        pacerThread.Start();

        while (!durationCts.IsCancellationRequested)
        {
            Thread.Sleep(500);
            int remaining = (int)(_config.Duration - (DateTime.Now - startTime).TotalSeconds);
            Console.Write("\rTime remaining: {0} seconds", Math.Max(0, remaining));
        }

        pacerThread.Join();

        Thread.Sleep(2000); // grace for in-flight responses
        Dispose();

        return _result;
    }
}
