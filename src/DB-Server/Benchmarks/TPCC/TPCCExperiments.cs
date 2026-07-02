using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network.Protos;

namespace Minerva.DB_Server.Benchmarks.TPCC;

public class TPCCExperiments
{
    public enum TPCCTxType
    {
        NewOrder,
        Payment,
    }

    private readonly IQueryHandler _queryHandler;
    private readonly int _numWarehouses;
    private readonly int _workerCount;
    private readonly TimeSpan _duration;
    private readonly TimeSpan _warmup;
    private readonly ThreadLocal<TPCCRandom> _randLocal = new(() => new TPCCRandom());
    private TPCCRandom _rand => _randLocal.Value;

    private readonly ConcurrentBag<TxRecord> _records = [];
    private long _sent;
    private long _executed;
    private long _failed;

    public TPCCExperiments(
        IQueryHandler queryHandler,
        int numWarehouses,
        int workerCount,
        TimeSpan duration,
        TimeSpan warmup = default)
    {
        _queryHandler = queryHandler ?? throw new ArgumentNullException(nameof(queryHandler));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(numWarehouses);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(workerCount);

        _numWarehouses = numWarehouses;
        _workerCount = workerCount;
        _duration = duration;
        _warmup = warmup;
    }

    public async Task RunAsync(bool loadDatabase = true, CancellationToken ct = default)
    {
        if (loadDatabase)
        {
            var loader = new TPCCLoader(_queryHandler, _numWarehouses);
            await loader.LoadAsync(ct);
        }

        if (_warmup > TimeSpan.Zero)
        {
            Console.WriteLine($"TPC-C warmup for {_warmup.TotalSeconds:F0}s with {_workerCount} workers.");
            await RunWorkersAsync(_warmup, recordResults: false, ct);
        }

        Console.WriteLine($"TPC-C benchmark for {_duration.TotalSeconds:F0}s with {_workerCount} workers, {_numWarehouses} warehouses.");
        var wall = Stopwatch.StartNew();
        await RunWorkersAsync(_duration, recordResults: true, ct);
        wall.Stop();

        PrintResults(wall.Elapsed);
    }

    private async Task RunWorkersAsync(TimeSpan window, bool recordResults, CancellationToken ct)
    {
        using var endCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        endCts.CancelAfter(window);

        var workers = new Task[_workerCount];
        for (int i = 0; i < _workerCount; i++)
        {
            workers[i] = Task.Run(() => WorkerLoopAsync(recordResults, endCts.Token), ct);
        }

        await Task.WhenAll(workers);
    }

    private async Task WorkerLoopAsync(bool recordResults, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var (type, query) = GetNextQuery();
            var start = DateTime.UtcNow;
            Interlocked.Increment(ref _sent);

            bool executed = false;
            try
            {
                var (ok, _) = await _queryHandler.ReceivedQuery(query, ct);
                executed = ok;
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch
            {
                executed = false;
            }

            var end = DateTime.UtcNow;
            if (executed) Interlocked.Increment(ref _executed);
            else Interlocked.Increment(ref _failed);

            if (recordResults)
            {
                _records.Add(new TxRecord
                {
                    Type = type,
                    Start = start,
                    End = end,
                    Executed = executed,
                });
            }
        }
    }

    public (TPCCTxType type, ClientRequest query) GetNextQuery()
    {
        var mix = _rand.RandInt(1, 100);

        // TPC-C transaction mix: 50% NewOrder, 50% Payment (matches client-side TPCC.cs)
        if (mix <= 50)
        {
            return (TPCCTxType.NewOrder, ExecuteNewOrder());
        }
        return (TPCCTxType.Payment, ExecutePayment());
    }

    private ClientRequest ExecuteNewOrder()
    {
        int w_id = _rand.RandInt(1, _numWarehouses);
        int d_id = _rand.RandInt(1, 10);
        int c_id = _rand.GetCustomerId();
        int ol_cnt = _rand.RandInt(5, 15);

        var newOrder = new TPCCNO
        {
            W_ID = w_id,
            D_ID = d_id,
            C_ID = c_id,
            O_ID = 0,
            Items = [],
        };

        for (int i = 0; i < ol_cnt; i++)
        {
            int ol_i_id = _rand.GetItemId();
            int ol_supply_w_id = w_id;
            if (_numWarehouses > 1 && _rand.RandInt(1, 100) == 1)
            {
                do
                {
                    ol_supply_w_id = _rand.RandInt(1, _numWarehouses);
                } while (ol_supply_w_id == w_id);
            }
            int ol_quantity = _rand.RandInt(1, 10);

            newOrder.Items.Add(new NOItem
            {
                I_ID = ol_i_id,
                W_ID = ol_supply_w_id,
                Q = ol_quantity,
            });
        }

        return new ClientRequest
        {
            Type = QueryType.Tpccno,
            Tpccno = newOrder,
        };
    }

    private ClientRequest ExecutePayment()
    {
        int w_id = _rand.RandInt(1, _numWarehouses);
        int d_id = _rand.RandInt(1, 10);
        decimal h_amount = _rand.RandDecimal(1.00m, 5000.00m, 2);

        int c_w_id, c_d_id;
        // TPC-C 2.5.1.2: 85% of payments are for the home warehouse
        if (_numWarehouses > 1 && _rand.RandInt(1, 100) <= 15)
        {
            do
            {
                c_w_id = _rand.RandInt(1, _numWarehouses);
            } while (c_w_id == w_id);
            c_d_id = _rand.RandInt(1, 10);
        }
        else
        {
            c_w_id = w_id;
            c_d_id = d_id;
        }

        var payment = new TPCCP
        {
            WID = c_w_id,
            DID = c_d_id,
            CID = -1,
            CLAST = string.Empty,
            AMOUNT = (long)h_amount,
        };

        // TPC-C 2.5.1.3: 60% of payments are by last name
        if (_rand.RandInt(1, 100) <= 60)
        {
            payment.CLAST = _rand.GetNonUniformCustomerLastNameRun();
        }
        else
        {
            payment.CID = _rand.GetCustomerId();
        }

        return new ClientRequest
        {
            Type = QueryType.Tpccp,
            Tpccp = payment,
        };
    }

    private void PrintResults(TimeSpan wallClock)
    {
        var records = _records.ToList();
        long sent = Interlocked.Read(ref _sent);
        long executed = Interlocked.Read(ref _executed);
        long failed = Interlocked.Read(ref _failed);

        Console.WriteLine("===================================================");
        Console.WriteLine("TPC-C Server-Side Benchmark Results");
        Console.WriteLine($"Wall clock: {wallClock.TotalSeconds:F2}s, workers: {_workerCount}, warehouses: {_numWarehouses}");
        Console.WriteLine($"Sent: {sent}, Executed: {executed}, Failed: {failed}");

        var executedRecords = records.Where(r => r.Executed).ToList();
        if (executedRecords.Count == 0)
        {
            Console.WriteLine("No executed transactions recorded.");
            Console.WriteLine("===================================================");
            return;
        }

        var minStart = executedRecords.Min(r => r.Start);
        var maxEnd = executedRecords.Max(r => r.End);
        double elapsed = (maxEnd - minStart).TotalSeconds;
        double throughput = elapsed > 0 ? executedRecords.Count / elapsed : 0;
        Console.WriteLine($"Overall throughput: {throughput:F2} txns/sec");

        foreach (TPCCTxType type in Enum.GetValues<TPCCTxType>())
        {
            var typed = executedRecords.Where(r => r.Type == type).ToList();
            if (typed.Count == 0) continue;

            var latencies = typed
                .Select(r => (r.End - r.Start).TotalMilliseconds)
                .OrderBy(x => x)
                .ToList();

            double avg = latencies.Average();
            double med = latencies[latencies.Count / 2];
            double p95 = latencies[(int)(latencies.Count * 0.95)];
            double p99 = latencies[(int)(latencies.Count * 0.99)];

            Console.WriteLine($"--- {type} ---");
            Console.WriteLine($"Count: {typed.Count}");
            Console.WriteLine($"Latency avg/med/p95/p99 ms: {avg:F2} / {med:F2} / {p95:F2} / {p99:F2}");
        }
        Console.WriteLine("===================================================");
    }

    private struct TxRecord
    {
        public TPCCTxType Type;
        public DateTime Start;
        public DateTime End;
        public bool Executed;
    }
}
