using System;
using System.Collections.Generic;
using MemoryPack;
using Minerva.DB_Server.Network.Protos;

namespace Minerva.DB_Server.OCCModule;

public enum OCCMessageType : byte
{
    ValidateRequest = 1,
    ValidateReply = 2,
    Commit = 3,
    Abort = 4,
}

/// <summary>
/// A (key, version) pair recorded during the read phase.
/// Named type required: MemoryPack cannot serialize List{(string,long)} tuples reliably.
/// </summary>
[MemoryPackable]
public partial class OCCReadVersion
{
    public string Key { get; set; }
    public long Version { get; set; }
}

/// <summary>
/// Envelope for all OCC inter-node messages.
/// </summary>
[MemoryPackable]
public partial class OCCMessage
{
    public OCCMessageType Type { get; set; }

    public Guid RequestId { get; set; }
    public int CoordinatorReplicaId { get; set; }
    public int Tid { get; set; }

    // Globally-unique commit version assigned by the coordinator at commit time
    // (high 16 bits = replicaId, low 48 bits = per-coordinator counter).
    // Propagated to peers so all nodes bump the same version value.
    public long CommitTimestamp { get; set; }

    // Read set for backward validation (ValidateRequest).
    public List<OCCReadVersion> ReadVersions { get; set; }

    // Write keys for reservation (ValidateRequest / Commit / Abort).
    public List<string> WriteKeys { get; set; }

    // Write data for apply on commit (Commit).
    public WriteSet WriteSet { get; set; }

    // ValidateReply.
    public bool Valid { get; set; }
}

/// <summary>
/// Thrown by OCCTransaction.Complete() when validation fails (local or remote).
/// Carries the transaction reference so the query handler can call Abort() even when
/// plan.Execute() throws before the handler's `tx =` assignment runs.
/// </summary>
public class OCCValidationException : Exception
{
    public OCCTransaction Transaction { get; }

    public OCCValidationException(string message) : base(message) { }
    public OCCValidationException(string message, OCCTransaction transaction) : base(message)
    {
        Transaction = transaction;
    }
}
