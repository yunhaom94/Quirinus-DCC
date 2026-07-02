using MemoryPack;
using System.Collections.Generic;
using Minerva.DB_Server.CRDT;

namespace Minerva.DB_Server.Network.Protos;

public enum GrpcBatchStatus
{
    Active = 0,
    LocalCompleted = 1,
    Available = 2,
    PoASent = 3,
    Committed = 4
}


public enum TxConflict
{
    Conflict = 0,
    None = 1,
    Stale = 2,
    NonExecuted = 3
}

[MemoryPackable]
public partial class TransactionRecord
{
    public int Tid { get; set; }

    public long SiloTid { get; set; }

    public List<int> PrevTids { get; set; }

    public ClientRequest Query { get; set; }

    public WriteSet WriteSet { get; set; }

    public ReadSet ReadSet { get; set; }

    public KeyAccessedFromSnapshotStore KeyAccessedFromSnapshot { get; set; }

    // default to conflict, because ConflictGraphSolver returns only the non conflict ones.
    public TxConflict ConflictStatus = TxConflict.Conflict;
    // used for determinstic re-execution
    public int SourceReplicaId;

    // Reordering: this txn's entire read set was served from the immutable snapshot.
    // Replicated so every replica drops the identical RW edges (determinism).
    public bool ReadFromSnapshot;

    // CRDT: commutative counter operations applied at global commit (null/empty for non-CRDT txns).
    public OpSet Ops { get; set; }

    // CRDT: this txn's result is final-once-durable (counter-only + conflict-free inserts) => fast-path.
    public bool CrdtFastPathEligible { get; set; }

    public TransactionRecord()
    {
        PrevTids = [];
    }

}

// [MemoryPackable]
// public partial class BatchMsg
// {
//     public GrpcBatchStatus Status { get; set; }
    
//     public int BatchId { get; set; }
    
//     public int SourceReplicaId { get; set; }
    
//     public List<TransactionRecord> Transactions { get; set; }
// }