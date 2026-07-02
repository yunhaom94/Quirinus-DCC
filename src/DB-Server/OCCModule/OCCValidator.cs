using System.Collections.Generic;
using Minerva.DB_Server.Network;

namespace Minerva.DB_Server.OCCModule;

/// <summary>
/// Node-local OCC version tracker and reservation gate.
///
/// Owns:
///   - a version map: key → last committed timestamp (absent ⇒ 0)
///   - a reservation map: key → committing txnId (present ⇒ some txn is in the validate→apply window)
///
/// Pure, network-free — unit-testable in isolation.
///
/// TryValidate:
///   Under lock — check every read key's version matches the stamped version AND is not reserved
///   by a different txn; check every write key is not reserved by a different txn.
///   On success: reserve all write keys for txnId, return true.
///   On failure: reserve nothing, return false.
///
/// Apply:
///   Set each write key's version to commitTs; clear this txn's reservations.
///
/// ReleaseReservations:
///   Clear reservations for txnId (abort path).
///
/// CurrentVersion:
///   Read the current version for a key (used during the OCC read phase to stamp reads).
/// </summary>
public class OCCValidator
{
    private readonly Dictionary<string, long> _versions = new();
    private readonly Dictionary<string, (int replica, int tid)> _reserved = new();
    private readonly object _lock = new();

    /// <summary>
    /// Return the current committed version for key. Absent ⇒ 0 (never written).
    /// Called during the transaction read phase to stamp read versions.
    /// </summary>
    public long CurrentVersion(string key)
    {
        lock (_lock)
        {
            return _versions.TryGetValue(key, out var v) ? v : 0L;
        }
    }

    /// <summary>
    /// Attempt to validate and reserve write keys for txnId.
    ///
    /// Under one lock:
    ///   For each read version: current version must equal stamped version AND key must not be
    ///   reserved by a DIFFERENT txn (a reservation signals an in-progress committer that may
    ///   change the value — even if versions haven't been bumped yet).
    ///   For each write key: must not be reserved by a different txn.
    ///
    /// On success: all write keys reserved for txnId → return true.
    /// On failure: nothing reserved → return false.
    /// </summary>
    public bool TryValidate(
        IReadOnlyList<OCCReadVersion> reads,
        IReadOnlyList<string> writeKeys,
        (int replica, int tid) txnId)
    {
        lock (_lock)
        {
            // Validate all reads.
            foreach (var rv in reads)
            {
                long currentVer = _versions.TryGetValue(rv.Key, out var v) ? v : 0L;
                if (currentVer != rv.Version)
                    return false;

                // Reserved by another txn: that txn is about to bump this key's version.
                if (_reserved.TryGetValue(rv.Key, out var holder) && holder != txnId)
                    return false;
            }

            // Check write keys are free.
            foreach (var key in writeKeys)
            {
                if (_reserved.TryGetValue(key, out var holder) && holder != txnId)
                    return false;
            }

            // All checks passed — reserve write keys.
            foreach (var key in writeKeys)
                _reserved[key] = txnId;

            return true;
        }
    }

    /// <summary>
    /// Commit path: bump each write key's version to commitTs and clear reservations for txnId.
    /// Must be called after ApplyWriteSet so the version bump reflects the committed state.
    /// </summary>
    public void Apply(IReadOnlyList<string> writeKeys, long commitTs, (int replica, int tid) txnId)
    {
        lock (_lock)
        {
            foreach (var key in writeKeys)
            {
                _versions[key] = commitTs;
                // Clear only if still reserved by this txn.
                if (_reserved.TryGetValue(key, out var holder) && holder == txnId)
                    _reserved.Remove(key);
            }
        }
    }

    /// <summary>
    /// Abort path: release reservations held by txnId on writeKeys.
    /// </summary>
    public void ReleaseReservations((int replica, int tid) txnId, IReadOnlyList<string> writeKeys)
    {
        lock (_lock)
        {
            foreach (var key in writeKeys)
            {
                if (_reserved.TryGetValue(key, out var holder) && holder == txnId)
                    _reserved.Remove(key);
            }
        }
    }
}

/// <summary>
/// IReceivedRequestHandler adapter: dispatches inbound OCCMessages to the coordinator.
/// Used by Server.HandleServerMessageAsync for the OCCMsg stream.
/// </summary>
public class ReceivedOCCHandler : IReceivedRequestHandler<OCCMessage>
{
    private readonly OCCCoordinator _coordinator;

    public ReceivedOCCHandler(OCCCoordinator coordinator)
    {
        _coordinator = coordinator;
    }

    public void HandleMessage(OCCMessage message) => _coordinator.DispatchMessage(message);
}
