using System;
using System.Threading;
using System.Threading.Tasks;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network.Protos;

namespace Minerva.DB_Server.Benchmarks.TPCC;

public class TPCCLoader
{
    private readonly IQueryHandler _queryHandler;
    private readonly int _numWarehouses;
    private int _totalQueries;
    private int _queriesRan;

    public float Progress => _totalQueries == 0 ? 0f : (float)_queriesRan / _totalQueries;

    public TPCCLoader(IQueryHandler queryHandler, int numWarehouses)
    {
        _queryHandler = queryHandler;
        _numWarehouses = numWarehouses;
        _totalQueries = ComputeTotalQueries(numWarehouses);
    }

    private static int ComputeTotalQueries(int numWarehouses)
    {
        int items = 100;
        int warehouses = numWarehouses;
        int districts = numWarehouses * 10;
        int customers = numWarehouses * 10 * 30;
        int stock = numWarehouses * 100;
        int orders = numWarehouses * 10 * 30;
        int history = numWarehouses * 10 * 30;
        return items + warehouses + districts + customers + stock + orders + history;
    }

    public async Task LoadAsync(CancellationToken ct = default)
    {
        Console.WriteLine($"TPC-C server-side load starting with {_numWarehouses} warehouses ({_totalQueries} load txns).");

        await LoadItemsAsync(ct);
        await LoadWarehousesAsync(ct);
        await LoadInitialOrdersAsync(ct);
        await LoadInitialHistoryAsync(ct);

        Console.WriteLine("TPC-C server-side load complete.");
    }

    private async Task SubmitAsync(ClientRequest query, CancellationToken ct)
    {
        var (executed, result) = await _queryHandler.ReceivedQuery(query, ct);
        if (!executed)
        {
            throw new InvalidOperationException($"Load query {query.Type} failed: {result}");
        }
        Interlocked.Increment(ref _queriesRan);
    }

    private async Task LoadItemsAsync(CancellationToken ct)
    {
        for (int i = 0; i < 100; i++)
        {
            var query = new ClientRequest
            {
                Type = QueryType.Tpccli,
                Tpccli = new TPCCLI { I = i }
            };
            await SubmitAsync(query, ct);
        }
    }

    private async Task LoadWarehousesAsync(CancellationToken ct)
    {
        for (int w = 1; w <= _numWarehouses; w++)
        {
            var query = new ClientRequest
            {
                Type = QueryType.Tpcclw,
                Tpcclw = new TPCCLW { W = w }
            };
            await SubmitAsync(query, ct);

            await LoadDistrictsAsync(w, ct);
            await LoadStockAsync(w, ct);
        }
    }

    private async Task LoadDistrictsAsync(int warehouseId, CancellationToken ct)
    {
        for (int d = 1; d <= 10; d++)
        {
            var query = new ClientRequest
            {
                Type = QueryType.Tpccld,
                Tpccld = new TPCCLD
                {
                    D = d,
                    WarehouseId = warehouseId,
                }
            };
            await SubmitAsync(query, ct);

            await LoadCustomersAsync(warehouseId, d, ct);
        }
    }

    private async Task LoadCustomersAsync(int warehouseId, int districtId, CancellationToken ct)
    {
        for (int c = 0; c < 30; c++)
        {
            var query = new ClientRequest
            {
                Type = QueryType.Tpcclc,
                Tpcclc = new TPCCLC
                {
                    WarehouseId = warehouseId,
                    DistrictID = districtId,
                    C = c
                }
            };
            await SubmitAsync(query, ct);
        }
    }

    private async Task LoadStockAsync(int warehouseId, CancellationToken ct)
    {
        for (int i = 0; i < 100; i++)
        {
            var query = new ClientRequest
            {
                Type = QueryType.Tpccls,
                Tpccls = new TPCCLS
                {
                    I = i,
                    WarehouseId = warehouseId,
                }
            };
            await SubmitAsync(query, ct);
        }
    }

    private async Task LoadInitialOrdersAsync(CancellationToken ct)
    {
        for (int w = 1; w <= _numWarehouses; w++)
        {
            for (int d = 1; d <= 10; d++)
            {
                for (int o = 0; o < 30; o++)
                {
                    var query = new ClientRequest
                    {
                        Type = QueryType.Tpcclio,
                        Tpcclio = new TPCCLIO
                        {
                            D = d,
                            W = w,
                            O = o
                        }
                    };
                    await SubmitAsync(query, ct);
                }
            }
        }
    }

    private async Task LoadInitialHistoryAsync(CancellationToken ct)
    {
        for (int w = 1; w <= _numWarehouses; w++)
        {
            for (int d = 1; d <= 10; d++)
            {
                for (int c = 0; c < 30; c++)
                {
                    var query = new ClientRequest
                    {
                        Type = QueryType.Tpcclh,
                        Tpcclh = new TPCCLH
                        {
                            D = d,
                            W = w,
                            C = c
                        }
                    };
                    await SubmitAsync(query, ct);
                }
            }
        }
    }
}
