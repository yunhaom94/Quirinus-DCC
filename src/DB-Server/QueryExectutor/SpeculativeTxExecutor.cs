using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.QueryExecutor;



public class SpeculativeTxExecutor
{
    private readonly IQueryParser _queryParser;
    private readonly MinervaSiloTxManager _transactionManager;
    private readonly ITransactionManager _highContentionTxManager;
    private readonly ILogger _logger = LoggerManager.GetLogger();

    private ReaderWriterLockSlim SetNewStateLock = new(LockRecursionPolicy.NoRecursion);
    private TempStorage _backBuffer;

    public SpeculativeTxExecutor(IQueryParser queryParser, PersistentStorage persistedDB,
        IsolationLevel level = IsolationLevel.SER, bool serReordering = false, bool readOnlyAutoDetect = false,
        bool useCrdt = false)
    {
        _transactionManager = useCrdt
            ? new Minerva.DB_Server.CRDT.CRDTTxManager(persistedDB, serReordering, readOnlyAutoDetect)
            : new MinervaSiloTxManager(persistedDB, level, serReordering, readOnlyAutoDetect);
        // Under CRDT the high-contention path must also record counter ops, so it uses a CRDT-aware
        // probe transaction (CRDTHighContentionTx). Otherwise ops would be dropped on the HC path.
        _highContentionTxManager = useCrdt
            ? new Minerva.DB_Server.CRDT.CRDTHighContentionTxManager(persistedDB, _transactionManager)
            : new HighContentionTxManager(persistedDB, _transactionManager);
        _queryParser = queryParser;
    }

    public void SetNewTempStates(List<string> databases = null)
    {
        if (databases is not null)
        {
            _transactionManager.TemporaryState = new TempStorage();
            _backBuffer = new TempStorage();
            return;
        }

        // Swap front/back under the write lock — readers drain, then run on the new (already-empty) front.
        TempStorage oldFront;
        SetNewStateLock.EnterWriteLock();
        try
        {
            oldFront = _transactionManager.TemporaryState;
            _transactionManager.TemporaryState = _backBuffer;
        }
        finally
        {
            SetNewStateLock.ExitWriteLock();
        }

        // Clear the now-idle buffer outside the lock so OCC readers don't block on it.
        oldFront.Clear();
        _backBuffer = oldFront;
    }

    public SiloTx OCCExecuteSingle(ClientRequest query, bool highContentionMode)
    {
        // Under CRDT the high-contention path is served by CRDTHighContentionTxManager, which produces a
        // CRDTHighContentionTx that records counter ops — so HC mode is safe with CRDT and is no longer
        // forced off here.
        if (!highContentionMode)
        {
            IExecutionPlan plan = _queryParser.ParseSQL(query, _transactionManager);
            SiloTx tx = null;
            while (true)
            {
                SetNewStateLock.EnterReadLock();
                try
                {
                    tx = (SiloTx)plan.Execute();
                    return tx;
                }
                catch (TransactionFailedException)
                {
                    ////_logger.LogTrace("Transaction failed due to a conflict. Retrying...");
                }
                catch (TransactionAbortedException)
                {
                    ////_logger.LogTrace("Transaction aborted by user request.");
                    return tx;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "An unexpected error occurred during OCC execution.");
                    throw; // For testing, re-throw the exception
                }
                finally
                {
                    SetNewStateLock.ExitReadLock();
                }
            }
        }
        else
        {
            IExecutionPlan plan = _queryParser.ParseSQL(query, _highContentionTxManager);
            return (HighContentionTx)plan.Execute();
        }
    }
}