using System;
using System.Collections.Generic;

namespace Minerva.DB_Server.TwoPLModule;

/// <summary>
/// Node-local 2PL lock table.
///
/// Keys are opaque strings (encoded by TwoPLTransaction). The lock table is a flat
/// dictionary keyed by the string representation of the lock key.
///
/// Supports read-read sharing, write exclusivity, and Wound-Wait deadlock prevention:
///   - Older requester (smaller priority) that conflicts with a younger holder:
///     wound all younger conflicting holders, grant the lock.
///   - Younger requester that conflicts with an older holder: deny.
///
/// Also supports read→write upgrade for the same transaction.
/// Pure, network-free — no I/O. Unit-testable in isolation.
/// </summary>
public class TwoPLLockManager
{
    private sealed class LockEntry
    {
        public (int replica, int tid) TxnId;
        public TwoPLPriority Priority;
        public LockMode2PL Mode;
        // Set once the holder enters its commit/replication phase. A committing holder is
        // NON-WOUNDABLE: its write lock gates a committed value that is still propagating to
        // peers, so it must stay held until the coordinator releases it after replication.
        public bool Committing;
    }

    // key -> list of granted holders (all have been granted; request = pending wait in caller)
    private readonly Dictionary<string, List<LockEntry>> _table = new();
    private readonly object _lock = new();

    /// <summary>
    /// Try to grant a lock for txnId on key with the given mode.
    /// On conflict, applies Wound-Wait: if requester is older than ALL conflicting holders,
    /// wound those holders (add to woundedSet) and grant; otherwise deny.
    /// For same-transaction re-entry (upgrade), handles read→write upgrade.
    /// </summary>
    public LockGrantResult TryGrant(
        (int replica, int tid) txnId,
        TwoPLPriority priority,
        LockMode2PL mode,
        string key,
        HashSet<(int, int)> woundedSet)
    {
        lock (_lock)
        {
            if (!_table.TryGetValue(key, out var holders))
            {
                holders = new List<LockEntry>();
                _table[key] = holders;
            }

            // Check if same txn already holds a lock on this key (upgrade or re-entry)
            LockEntry existing = null;
            foreach (var h in holders)
            {
                if (h.TxnId == txnId)
                {
                    existing = h;
                    break;
                }
            }

            if (existing != null)
            {
                // Same txn: if already have write, nothing to do; if have read and want write -> upgrade
                if (existing.Mode == LockMode2PL.Write)
                    return LockGrantResult.Granted;
                if (mode == LockMode2PL.Read)
                    return LockGrantResult.Granted;
                // Upgrading read -> write: check if other holders conflict
                // Fall through to conflict check below, but exclude self from conflict check
            }

            // Collect conflicting holders (not self)
            var conflicting = new List<LockEntry>();
            foreach (var h in holders)
            {
                if (h.TxnId == txnId) continue;
                if (IsConflict(mode, h.Mode))
                    conflicting.Add(h);
            }

            if (conflicting.Count == 0)
            {
                // No conflict — grant
                if (existing != null)
                {
                    // Upgrade
                    existing.Mode = LockMode2PL.Write;
                }
                else
                {
                    holders.Add(new LockEntry { TxnId = txnId, Priority = priority, Mode = mode });
                }
                return LockGrantResult.Granted;
            }

            // A committing holder is mid-replication and NON-WOUNDABLE: its committed write must
            // reach all replicas before the lock frees, otherwise a reader that acquired the freed
            // lock could see a stale value. Deny the requester (it backs off and retries) — even
            // if the requester is older. This is what makes "release only after replicated" hold.
            foreach (var h in conflicting)
            {
                if (h.Committing)
                    return LockGrantResult.Denied;
            }

            // Wound-Wait: requester must be older than ALL conflicting holders to wound them
            bool requesterIsOlderThanAll = true;
            foreach (var h in conflicting)
            {
                if (!priority.IsOlderThan(h.Priority))
                {
                    requesterIsOlderThanAll = false;
                    break;
                }
            }

            if (!requesterIsOlderThanAll)
            {
                // Younger requester -> deny
                return LockGrantResult.Denied;
            }

            // Older requester -> wound all conflicting holders, then grant
            foreach (var h in conflicting)
            {
                woundedSet.Add(h.TxnId);
                // Remove them from the holder list (they'll abort and release)
                holders.Remove(h);
            }

            if (existing != null)
            {
                existing.Mode = LockMode2PL.Write;
            }
            else
            {
                holders.Add(new LockEntry { TxnId = txnId, Priority = priority, Mode = mode });
            }
            return LockGrantResult.Granted;
        }
    }

    private static bool IsConflict(LockMode2PL requested, LockMode2PL held)
    {
        // Write conflicts with everything; Read conflicts only with Write
        return requested == LockMode2PL.Write || held == LockMode2PL.Write;
    }

    /// <summary>
    /// Release all locks held by txnId (full table scan — for remote unlock messages).
    /// </summary>
    public void ReleaseAll((int replica, int tid) txnId)
    {
        lock (_lock)
        {
            var toRemove = new List<string>();
            foreach (var (key, holders) in _table)
            {
                for (int i = holders.Count - 1; i >= 0; i--)
                {
                    if (holders[i].TxnId == txnId)
                    {
                        holders.RemoveAt(i);
                        break;
                    }
                }
                if (holders.Count == 0)
                    toRemove.Add(key);
            }
            foreach (var k in toRemove)
                _table.Remove(k);
        }
    }

    /// <summary>
    /// Release all locks held by txnId for the given write keys and read keys.
    /// </summary>
    public void Release(
        (int replica, int tid) txnId,
        IReadOnlyList<string> writeKeys,
        IReadOnlyList<string> readKeys)
    {
        lock (_lock)
        {
            ReleaseKeys(txnId, writeKeys);
            ReleaseKeys(txnId, readKeys);
        }
    }

    /// <summary>
    /// Atomically verify the txn still holds a WRITE lock on every key in writeKeys and pin them
    /// all non-woundable (commit/replication phase). Returns false if any is missing — the txn was
    /// wounded during the commit handoff and must abort instead of committing a doomed write (which
    /// would be a lost update / stale read). Runs in ONE critical section under _lock, the same lock
    /// TryGrant's wound takes, so there is no window between the "still held?" check and the pin:
    /// either we pin first (and the later wound is denied) or the wound removes the lock first (and
    /// we see it missing and bail). Only write locks gate committed values, so only those are pinned.
    /// </summary>
    public bool TryMarkCommitting((int replica, int tid) txnId, IReadOnlyList<string> writeKeys)
    {
        lock (_lock)
        {
            // Pass 1: every write lock must still be held by this txn.
            foreach (var key in writeKeys)
            {
                if (!_table.TryGetValue(key, out var holders)) return false;
                bool held = false;
                foreach (var h in holders)
                    if (h.TxnId == txnId && h.Mode == LockMode2PL.Write) { held = true; break; }
                if (!held) return false;
            }
            // Pass 2: pin them all non-woundable.
            foreach (var key in writeKeys)
                foreach (var h in _table[key])
                    if (h.TxnId == txnId) { h.Committing = true; break; }
            return true;
        }
    }

    private void ReleaseKeys((int replica, int tid) txnId, IReadOnlyList<string> keys)
    {
        foreach (var key in keys)
        {
            if (!_table.TryGetValue(key, out var holders)) continue;
            for (int i = holders.Count - 1; i >= 0; i--)
            {
                if (holders[i].TxnId == txnId)
                {
                    holders.RemoveAt(i);
                    break;
                }
            }
            if (holders.Count == 0)
                _table.Remove(key);
        }
    }
}
