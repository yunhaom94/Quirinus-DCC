using System;
using MemoryPack;
using Minerva.DB_Server.Network.Protos;

namespace Minerva.DB_Server.TwoPLModule;

public enum TwoPLMessageType : byte
{
    LockRequest = 1,
    LockReply = 2,
    Unlock = 3,
    Wound = 4,
    UnlockAck = 5,  // peer -> coordinator: "I applied the committed write-set and released my locks"
}

/// <summary>
/// Envelope for all 2PL inter-node messages. Carries one of the message types.
/// </summary>
[MemoryPackable]
public partial class TwoPLMessage
{
    public TwoPLMessageType Type { get; set; }

    // LockRequest fields
    public Guid RequestId { get; set; }
    public int CoordinatorReplicaId { get; set; }
    public int Tid { get; set; }
    // PriorityTimestamp is the PRIMARY Wound-Wait key (pinned UtcNow.Ticks, stable across
    // wound-retries). PriorityReplica and PriorityTid are tie-breakers only.
    public long PriorityTimestamp { get; set; }
    public int PriorityReplica { get; set; }  // ReplicaPriority[coordinatorReplicaId] (tie-break)
    // PriorityTid is the stable priority tid for Wound-Wait ordering (P1-3).
    // Tid is the identity (unique per attempt); PriorityTid stays fixed across wound-retries.
    public int PriorityTid { get; set; }
    public LockMode2PL LockMode { get; set; }
    public string LockKey { get; set; }

    // LockReply fields
    public bool Granted { get; set; }

    // ApplyWrites fields
    public WriteSet WriteSet { get; set; }
}

public enum LockMode2PL : byte
{
    Read = 0,
    Write = 1,
}

/// <summary>
/// Global priority for Wound-Wait. The PRIMARY key is a wall-clock start timestamp
/// (UtcNow.Ticks), pinned once per client request and reused across wound-retries — so a
/// repeatedly-wounded txn ages and is guaranteed to eventually become the global-oldest and
/// win (liveness). ReplicaPriority and Tid are tie-breakers ONLY, giving a strict total order.
///
/// Making a fixed per-node value (ReplicaPriority) the primary key — as an earlier version did —
/// starves the lower-priority node: all its txns are permanently "younger" and get wounded on
/// every cross-node conflict. A time-like primary key advances at the same rate on every node,
/// so neither node is systematically older. Smaller = older = higher priority.
/// </summary>
public readonly struct TwoPLPriority : IComparable<TwoPLPriority>
{
    public readonly long Timestamp;       // primary: pinned UtcNow.Ticks (request start)
    public readonly int ReplicaPriority;  // tie-break
    public readonly int Tid;              // tie-break (ensures a strict total order)

    public TwoPLPriority(long timestamp, int replicaPriority, int tid)
    {
        Timestamp = timestamp;
        ReplicaPriority = replicaPriority;
        Tid = tid;
    }

    // Returns negative if this is older (higher priority) than other
    public int CompareTo(TwoPLPriority other)
    {
        int c = Timestamp.CompareTo(other.Timestamp);
        if (c != 0) return c;
        c = ReplicaPriority.CompareTo(other.ReplicaPriority);
        return c != 0 ? c : Tid.CompareTo(other.Tid);
    }

    public bool IsOlderThan(TwoPLPriority other) => CompareTo(other) < 0;

    public override string ToString() => $"(ts={Timestamp}, rep={ReplicaPriority}, tid={Tid})";
}

public enum LockGrantResult
{
    Granted,
    Denied,
}
