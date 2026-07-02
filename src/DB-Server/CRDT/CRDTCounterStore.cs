using System.Collections.Concurrent;
using System.Threading;
using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.CRDT;

// The persisted op-based CRDT counter layer. Holds the accumulated delta per
// (table, field, key) relative to the persisted row's baseline value. Deltas are commutative, so
// applying the union of all committed transactions' ops in any order converges on every replica.
// The true counter value = persisted row field (baseline) + GetDelta(...).
public class CRDTCounterStore
{
    private readonly record struct Key(Database Table, CounterField Field, long K0, long K1, long K2, long K3);

    // Boxed double so we can CAS-update atomically without a per-key lock.
    private sealed class Box { public double Value; }

    private readonly ConcurrentDictionary<Key, Box> _delta = new();

    public void Add(CounterOp op)
    {
        var key = new Key(op.Table, op.Field, op.K0, op.K1, op.K2, op.K3);
        var box = _delta.GetOrAdd(key, _ => new Box());
        // Lock-free atomic add for double (no Interlocked.Add(double) exists).
        double init, updated;
        do
        {
            init = Volatile.Read(ref box.Value);
            updated = init + op.Delta;
        }
        while (Interlocked.CompareExchange(ref box.Value, updated, init) != init);
    }

    public void ApplyOps(OpSet ops)
    {
        if (ops is null) return;
        foreach (var op in ops.Ops)
            Add(op);
    }

    public double GetDelta(Database table, CounterField field, long k0, long k1 = 0, long k2 = 0, long k3 = 0)
    {
        return _delta.TryGetValue(new Key(table, field, k0, k1, k2, k3), out var box)
            ? Volatile.Read(ref box.Value)
            : 0.0;
    }
}
