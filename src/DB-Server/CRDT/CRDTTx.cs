using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// A SER Silo transaction that additionally records commutative counter operations in an OpSet
// instead of read-modify-writing counter row fields. All OCC machinery (read validation, write-set
// locking, SerReordering) is inherited from SiloTx unchanged — used by NewOrder's D_NEXT_O_ID and
// S_QUANTITY, which stay on the OCC path.
public class CRDTTx : SiloTx, ICRDTTx
{
    public OpSet Ops { get; } = new();

    // Set by the execution plan: true when the transaction's outcome is final-once-durable
    // (only commutative ops + conflict-free inserts, cannot abort, no value-dependent result) and is
    // therefore fast-path eligible. Payment => true; NewOrder => false.
    public bool CrdtFastPathEligible { get; set; }

    public CRDTTx(int tid, PersistentStorage persistDb, ITempStorage tempState, MinervaSiloTxManager manager)
        : base(tid, persistDb, tempState, manager)
    {
    }

    public void AddCounter(Database table, CounterField field, double delta, long k0, long k1 = 0, long k2 = 0, long k3 = 0)
    {
        Ops.Add(table, field, delta, k0, k1, k2, k3);
    }
}
