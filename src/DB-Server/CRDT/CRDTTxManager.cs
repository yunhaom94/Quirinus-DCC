using System.Threading;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// Creates CRDTTx instances. CRDT mode is SER-only, so the isolation level is fixed to SER while
// still honoring the SerReordering / ReadOnlyAutoDetect flags inherited by SiloTx.
public class CRDTTxManager : MinervaSiloTxManager
{
    private readonly PersistentStorage _persistedDb;

    public CRDTTxManager(PersistentStorage persistedDb, bool serReordering, bool readOnlyAutoDetect)
        : base(persistedDb, IsolationLevel.SER, serReordering, readOnlyAutoDetect)
    {
        _persistedDb = persistedDb;
    }

    public override Transaction CreateTransaction()
    {
        if (TemporaryState == null)
        {
            throw new System.InvalidOperationException("Temporary state must be set before creating a transaction.");
        }

        int tid = Interlocked.Increment(ref NextTransactionId);
        return new CRDTTx(tid, _persistedDb, TemporaryState, this) { Level = IsolationLevel.SER };
    }
}
