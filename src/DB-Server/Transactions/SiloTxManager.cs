using System;
using System.Threading;
using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.Transactions;

public class MinervaSiloTxManager : ITransactionManager
{
    private readonly PersistentStorage _persistedDb;
    public TempStorage TemporaryState { get; set; }
    public int NextTransactionId;
    private long _nextSiloEpoch;

    // Per-worker last committed TID, per Silo paper §4.2 requirement (b):
    // a new TID must be larger than the worker's most recently chosen TID.
    // ThreadLocal gives each worker thread its own counter without locking.
    private readonly ThreadLocal<long> _lastCommitTid = new(() => 0);

    private const long TID_BITS_MASK = 0xFFFFFFFFL; // low 32 bits (bits 3-31 = 29 seq bits, 0-2 = status)
    private const int EPOCH_SHIFT = 32;
    private const int STATUS_BITS_WIDTH = 3; // bits 0-2 reserved for LOCK_BIT, LATEST_BIT

    public readonly IsolationLevel Level;
    public readonly bool SerReordering;
    public readonly bool ReadOnlyAutoDetect;

    public MinervaSiloTxManager(PersistentStorage persistedDb, IsolationLevel level = IsolationLevel.SER,
        bool serReordering = false, bool readOnlyAutoDetect = false, TimeProvider timeProvider = null)
    {
        _persistedDb = persistedDb;
        Level = level;
        SerReordering = serReordering;
        ReadOnlyAutoDetect = readOnlyAutoDetect;
        NextTransactionId = 1;
        _nextSiloEpoch = 1;
    }

    public virtual Transaction CreateTransaction()
    {
        if (TemporaryState == null)
        {
            throw new InvalidOperationException("Temporary state must be set before creating a transaction.");
        }

        int tid = Interlocked.Increment(ref NextTransactionId);
        var tx = new SiloTx(tid, _persistedDb, TemporaryState, this) { Level = Level };

        return tx;
    }

    /// <summary>
    /// Generate a Silo TID after validation passes, per §4.2 of the paper.
    /// The TID is the smallest value that is:
    /// (a) larger than the TID of any record read or written by the transaction,
    /// (b) larger than this worker's most recently chosen TID, and
    /// (c) in the current global epoch.
    /// </summary>
    public long GenerateCommitTid(long maxReadWriteTid)
    {
        long lastTid = _lastCommitTid.Value;

        // Start with the max of all read/written TIDs and last commit TID (strip status bits)
        long maxTid = Math.Max(maxReadWriteTid, lastTid);

        // Get current epoch
        long epoch = Interlocked.Read(ref _nextSiloEpoch);

        // Extract the sequence part from maxTid (bits [STATUS_BITS_WIDTH, 28])
        long maxSeqShifted = maxTid & TID_BITS_MASK;
        long maxEpoch = (long)((ulong)maxTid >> EPOCH_SHIFT);

        long newTid;
        if (maxEpoch < epoch)
        {
            // New epoch — reset sequence to 1 (shifted above status bits)
            newTid = (epoch << EPOCH_SHIFT) | (1L << STATUS_BITS_WIDTH);
        }
        else
        {
            // Same epoch — increment by one sequence unit (1 << STATUS_BITS_WIDTH)
            newTid = (epoch << EPOCH_SHIFT) | ((maxSeqShifted + (1L << STATUS_BITS_WIDTH)) & TID_BITS_MASK);
        }

        _lastCommitTid.Value = newTid;
        return newTid;
    }

    public void AdvanceEpoch()
    {
        Interlocked.Increment(ref _nextSiloEpoch);
    }
}
