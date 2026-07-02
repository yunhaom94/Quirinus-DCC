using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.CRDT;

// The CRDT counterpart of HighContentionTx: it inherits the probe-only behaviour (collects read/write
// sets from persisted storage without OCC execution) and *additionally* records commutative counter ops
// in an OpSet. Without this, the high-contention path would run a CRDT plan on a plain HighContentionTx,
// whose `as ICRDTTx` cast is null, silently dropping every counter op (lost updates) — which is exactly
// why high-contention mode used to be disabled under UseCRDT.
//
// The ops are carried into the batch (Batch.Add) and folded into the persisted CRDTCounterStore exactly
// once at GlobalCommit, identical to the OCC path. The probed read/write sets drive deterministic
// re-execution of only the OCC fields; the re-execution runs on a DeterministicTx (not an ICRDTTx), so
// AddCounter no-ops there and counters are never double-applied.
public class CRDTHighContentionTx : HighContentionTx, ICRDTTx
{
    public OpSet Ops { get; } = new();

    // A high-contention transaction never executes its writes — only the OCC fields' keys are probed,
    // and their real values are produced only by deterministic re-execution at GlobalCommit. It can
    // therefore never be fast-path committed; the setter is intentionally a no-op so a CRDT plan's
    // `CrdtFastPathEligible = true` (e.g. Payment) cannot promote a non-executed transaction.
    public bool CrdtFastPathEligible { get => false; set { } }

    public CRDTHighContentionTx(int tid, PersistentStorage persistDb) : base(tid, persistDb)
    {
    }

    public void AddCounter(Database table, CounterField field, double delta, long k0, long k1 = 0, long k2 = 0, long k3 = 0)
    {
        Ops.Add(table, field, delta, k0, k1, k2, k3);
    }
}
