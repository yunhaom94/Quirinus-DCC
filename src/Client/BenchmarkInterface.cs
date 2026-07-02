using System;
using System.Threading;
using System.Threading.Tasks;

namespace Minerva.Client;

public enum RunnerKind
{
    ClosedLoop,
    Rate
}

public class BenchmarkInterface
{
    public BenchmarkConfig Config { get; init; }
    public BenchmarkRunnerBase runner { get; init; }

    /// <summary>
    /// Selection rule: clients wins when both are set; at least one must be set.
    /// </summary>
    public static RunnerKind SelectRunnerKind(BenchmarkConfig config)
    {
        if (config.Clients > 0)
        {
            if (config.TxnPerSec > 0)
                Console.WriteLine("Both 'clients' and 'txn_s' set; using 'clients' (closed-loop).");
            return RunnerKind.ClosedLoop;
        }

        if (config.TxnPerSec > 0)
            return RunnerKind.Rate;

        throw new InvalidOperationException("Benchmark config must set either 'clients' or 'txn_s'.");
    }

    public BenchmarkInterface(BenchmarkConfig config)
    {
        Config = config;

        IBenchmarkWorkload workload;

        if (Config.Type == BenchmarkType.YCSB)
            workload = new YCSB(config.YCSBConfig, config.PreLoadDB);
        else if (Config.Type == BenchmarkType.TPCC)
            workload = new TPCC(config.TPCCConfig);
        else
            throw new NotSupportedException($"Benchmark type '{Config.Type}' is not supported.");

        runner = SelectRunnerKind(config) switch
        {
            RunnerKind.Rate => new RateBenchmarkRunner(config, config.Servers, workload),
            _ => new BenchmarkRunner(config, config.Servers, workload),
        };
    }

    public void StartBenchmark()
    {
        Console.WriteLine("Starting benchmark: {0}", Config.BenchmarkName);

        if (!Config.PreLoadDB)
        {
            runner.LoadDatabase();
            Thread.Sleep(3000);
        }

        BenchmarkResult result = runner.RunBenchmark();
        result.ParseAndPrintResults();
    }
}
