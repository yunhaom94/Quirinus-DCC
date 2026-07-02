using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.CRDT;

// Implemented by any transaction that records commutative counter operations in an OpSet instead of
// read-modify-writing counter row fields. Two concrete types qualify: CRDTTx (the OCC path) and
// CRDTHighContentionTx (the high-contention probe-only path). Execution plans and Batch.Add dispatch
// through this interface so both paths capture and replicate the same ops.
public interface ICRDTTx
{
    OpSet Ops { get; }

    // True only when the transaction's outcome is final-once-durable (commutative ops + conflict-free
    // inserts, no value-dependent result, cannot abort) and may therefore be fast-path committed.
    // High-contention transactions never execute their writes, so they are never fast-path eligible.
    bool CrdtFastPathEligible { get; set; }

    void AddCounter(Database table, CounterField field, double delta, long k0, long k1 = 0, long k2 = 0, long k3 = 0);
}
