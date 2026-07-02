using System;
using System.Threading;
using System.Threading.Tasks;
using Minerva.DB_Server.Interface;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_server.Interface;

public sealed class TestInterface : IDBInterface
{
    private readonly IQueryHandler _queryHandler;
    private readonly CancellationTokenSource _cts = new();

    private TestInterface(IQueryHandler queryHandler)
    {
        _queryHandler = queryHandler ?? throw new ArgumentNullException(nameof(queryHandler));
    }

    public static TestInterface GetInstance(IQueryHandler queryHandler)
    {
        return new TestInterface(queryHandler);
    }

    volatile bool _running = true;
    public void Start()
    {
        while (_running)
        {
            Thread.Sleep(500);
        }
    }

    public void Stop()
    {
        _running = false;
        _cts.Cancel();
    }

    public async Task<TxResult> NewQuery(ClientRequest query)
    {
        var (executed, result) = await _queryHandler.ReceivedQuery(query, _cts.Token);
        return new TxResult { SeqId = query.SeqId, Executed = executed, TxResultStr = result };
    }
}
