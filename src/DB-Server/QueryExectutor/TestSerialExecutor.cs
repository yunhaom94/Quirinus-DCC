using System;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.QueryExecutor;

public class TestSerialExecutor
{
    private readonly IQueryParser _queryParser;
    private readonly TestDirectManager _transactionManager;
    private readonly object _serialLock = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();

    public TestSerialExecutor(IQueryParser queryParser, PersistentStorage persistedDB)
    {
        _transactionManager = new TestDirectManager(persistedDB);
        _queryParser = queryParser;
    }

    public TestDirectTx ExecuteSingle(ClientRequest query)
    {
        lock (_serialLock)
        {
            TestDirectTx tx = null;
            try
            {
                IExecutionPlan plan = _queryParser.ParseSQL(query, _transactionManager);
                tx = (TestDirectTx)plan.Execute();
                return tx;
            }
            catch (TransactionAbortedException)
            {
                return tx;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "An unexpected error occurred during serial execution.");
                throw;
            }
        }
    }
}
