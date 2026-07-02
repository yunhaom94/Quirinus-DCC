using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DotNext;
using DotNext.IO;
using DotNext.IO.Log;
using DotNext.Net.Cluster.Consensus.Raft;
using DotNext.Net.Cluster.Consensus.Raft.StateMachine;
using Microsoft.Extensions.Logging;
using Minerva.DB_Server;
using Minerva.DB_Server.Benchmarks;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.QueryExecutor;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.Transactions;

namespace Minerva.DB_Server.Raft;

public readonly struct ListLogEntry() : IRaftLogEntry
{
    /// <summary>The list of integers to append to the log.</summary>
    public required int[] Values { get; init; }

    /// <summary>The Raft term when this entry was created.</summary>
    public required long Term { get; init; }

    /// <summary>The timestamp when this entry was created.</summary>
    public DateTimeOffset Timestamp { get; } = DateTimeOffset.UtcNow;

    bool ILogEntry.IsSnapshot => false;

    bool IDataTransferObject.IsReusable => true;

    long? IDataTransferObject.Length => sizeof(int) + (Values.Length * sizeof(int)); // Count + Values

    /// <summary>
    /// Serializes the log entry to the writer.
    /// Format: [count:int32][value1:int32][value2:int32]...
    /// </summary>
    ValueTask IDataTransferObject.WriteToAsync<TWriter>(TWriter writer, CancellationToken token)
    {
        var buffer = new byte[sizeof(int) + (Values.Length * sizeof(int))];
        BinaryPrimitives.WriteInt32LittleEndian(buffer, Values.Length);
        for (int i = 0; i < Values.Length; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan((i + 1) * sizeof(int)), Values[i]);
        }
        return writer.Invoke(buffer, token);
    }

    /// <summary>
    /// Deserializes a list of integers from a byte buffer.
    /// </summary>
    public static int[] Parse(ReadOnlySpan<byte> buffer)
    {
        var count = BinaryPrimitives.ReadInt32LittleEndian(buffer);
        var values = new int[count];
        for (int i = 0; i < count; i++)
        {
            values[i] = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice((i + 1) * sizeof(int)));
        }
        return values;
    }

    /// <summary>
    /// Resilient deserialization used when applying entries from DotNext's write-ahead log.
    /// The trailing (most-recently-applied) entry can be handed to the state machine with extra
    /// framing/padding bytes prepended before its on-disk layout is finalized, which makes a naive
    /// <see cref="Parse"/> read a bogus length prefix (typically 0) and produce an empty cut.
    /// Because the wire format is self-describing — <c>[count:int32][value:int32 x count]</c> — we
    /// locate the real frame by finding the int-aligned offset whose length prefix is exactly
    /// consistent with the remaining bytes. Returns an empty array if no consistent frame exists
    /// (i.e. the entry is genuinely not a <see cref="ListLogEntry"/>, e.g. a Raft no-op barrier).
    /// </summary>
    public static int[] ParseResilient(ReadOnlySpan<byte> buffer)
    {
        for (int off = 0; off + sizeof(int) <= buffer.Length; off += sizeof(int))
        {
            int count = BinaryPrimitives.ReadInt32LittleEndian(buffer[off..]);
            if (count < 0)
            {
                continue;
            }
            if ((long)off + sizeof(int) + (long)count * sizeof(int) == buffer.Length)
            {
                var values = new int[count];
                for (int i = 0; i < count; i++)
                {
                    values[i] = BinaryPrimitives.ReadInt32LittleEndian(buffer[(off + (i + 1) * sizeof(int))..]);
                }
                return values;
            }
        }
        return [];
    }
}


public sealed class ListLogStateMachine : IStateMachine, ISupplier<IReadOnlyList<IReadOnlyList<int>>>
{
    // Filtered, non-empty consistent cuts in apply order. Raft no-op barrier entries (empty payload,
    // see ParseResilient) are never stored, so this is exactly the view Invoke() used to compute by
    // filtering on every call. Indices line up with the global epoch id, the same as before.
    private readonly List<int[]> _cuts = [];
    private readonly ReaderWriterLockSlim _lock = new();
    private long _appliedIndex;

    /// <summary>
    /// Fired after a non-empty entry has been applied and the write lock released.
    /// Subscribers must not throw; exceptions are swallowed.
    /// </summary>
    public Action OnEntryApplied;

    /// <summary>
    /// Gets the current log (thread-safe deep copy), skipping any no-op entries
    /// injected by Raft (e.g. leadership barrier entries with empty payload).
    /// </summary>
    public IReadOnlyList<IReadOnlyList<int>> Invoke()
    {
        _lock.EnterReadLock();
        try
        {
            var result = new List<IReadOnlyList<int>>(_cuts.Count);
            foreach (var entry in _cuts)
            {
                result.Add([.. entry]);
            }
            return result;
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }

    /// <summary>
    /// Gets the number of committed (non-empty) consistent cuts. O(1); avoids the full-log copy
    /// that <see cref="Invoke"/> performs.
    /// </summary>
    public int Count
    {
        get
        {
            _lock.EnterReadLock();
            try { return _cuts.Count; }
            finally { _lock.ExitReadLock(); }
        }
    }

    /// <summary>
    /// Fetches a single consistent cut by its filtered index (== global epoch id) without copying
    /// the whole log. The returned array is the stored, never-mutated instance; callers that need to
    /// hand it on to mutating code should copy it.
    /// </summary>
    public bool TryGet(int index, out int[] cut)
    {
        _lock.EnterReadLock();
        try
        {
            if ((uint)index < (uint)_cuts.Count)
            {
                cut = _cuts[index];
                return true;
            }
            cut = null;
            return false;
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }

    /// <summary>
    /// Gets the last applied log index.
    /// </summary>
    public long AppliedIndex => Volatile.Read(ref _appliedIndex);

    // ISnapshotManager implementation - no snapshots for purely in-memory state
    ISnapshot? ISnapshotManager.Snapshot => null;

    ValueTask ISnapshotManager.ReclaimGarbageAsync(long watermark, CancellationToken token)
        => ValueTask.CompletedTask;

    /// <summary>
    /// Applies a log entry to the state machine.
    /// Each entry appends a new list of integers to the log.
    /// </summary>
    ValueTask<long> IStateMachine.ApplyAsync(LogEntry entry, CancellationToken token)
    {
        bool applied = false;
        if (entry.TryGetPayload(out var payload))
        {
            var length = (int)payload.Length;
            var buffer = new byte[length];
            payload.CopyTo<byte>(buffer);

            // Resilient parse: DotNext may hand the trailing entry to the state machine with extra
            // framing/padding bytes prepended (observed 16/20 bytes for a 12-byte cut, zero-prefixed)
            // before its on-disk layout is finalized. A naive length-prefix read would then yield an
            // empty cut that Invoke() filters out, permanently stranding it in CommitHandler.
            var values = ListLogEntry.ParseResilient(buffer);

            _lock.EnterWriteLock();
            try
            {
                // Skip no-op barrier entries (empty payload) so cut indices stay contiguous; this is
                // the same filtering Invoke() used to do on every read, now done once on apply.
                if (values.Length > 0)
                {
                    _cuts.Add(values);
                }
                Volatile.Write(ref _appliedIndex, entry.Index);
                applied = true;
            }
            finally
            {
                _lock.ExitWriteLock();
            }
        }

        if (applied)
        {
            try { OnEntryApplied?.Invoke(); }
            catch { /* Raft apply must not fail because of a subscriber */ }
        }

        return ValueTask.FromResult(entry.Index);
    }

    /// <summary>
    /// Prints the current state of the log.
    /// </summary>
    public void PrintState()
    {
        _lock.EnterReadLock();
        try
        {
            Console.WriteLine($"[StateMachine] Log (applied index: {_appliedIndex}, {_cuts.Count} entries):");
            for (int i = 0; i < _cuts.Count; i++)
            {
                Console.WriteLine($"  [{i}]: [{string.Join(", ", _cuts[i])}]");
            }
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }
}



