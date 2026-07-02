using System.Threading;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// Produces CRDTHighContentionTx instead of HighContentionTx, so the high-contention probe path records
// counter ops under UseCRDT. Mirrors HighContentionTxManager (shares the OCC manager's tid counter).
public class CRDTHighContentionTxManager : ITransactionManager
{
    private readonly PersistentStorage _persistedDb;
    private readonly MinervaSiloTxManager _mtm;

    public CRDTHighContentionTxManager(PersistentStorage persistedDb, MinervaSiloTxManager mtm)
    {
        _persistedDb = persistedDb;
        _mtm = mtm;
    }

    public Transaction CreateTransaction()
    {
        return new CRDTHighContentionTx(Interlocked.Increment(ref _mtm.NextTransactionId), _persistedDb);
    }
}
