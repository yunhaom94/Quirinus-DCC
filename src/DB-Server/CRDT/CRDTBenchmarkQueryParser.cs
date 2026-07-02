using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// Routes TPC-C Payment/NewOrder to the CRDT plans; everything else (YCSB, TPC-C loaders) delegates to
// the standard BenchmarkQueryParser.
public class CRDTBenchmarkQueryParser : IQueryParser
{
    private readonly BenchmarkQueryParser _base = new();
    private readonly OrderIdAllocator _allocator;
    private readonly CRDTCounterStore _counterStore;

    public CRDTBenchmarkQueryParser(OrderIdAllocator allocator, CRDTCounterStore counterStore)
    {
        _allocator = allocator;
        _counterStore = counterStore;
    }

    public IExecutionPlan ParseSQL(ClientRequest query, ITransactionManager transactionManager)
    {
        return query.Type switch
        {
            QueryType.Tpccp => new CRDTPayment(query, transactionManager),
            QueryType.Tpccno => new CRDTNewOrder(query, transactionManager, _allocator, _counterStore),
            _ => _base.ParseSQL(query, transactionManager),
        };
    }
}
