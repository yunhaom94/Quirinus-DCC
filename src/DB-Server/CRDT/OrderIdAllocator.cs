using System.Collections.Concurrent;

namespace Minerva.DB_Server.CRDT;

// Per-replica, per-district order-ID source. Each replica draws from a disjoint namespace
// (O_ID mod numReplicas == replicaId), so two replicas never collide without any coordination —
// Bailis's per-server ID-pool technique that makes the uniqueness invariant I-confluent. IDs start
// above the LoadedOrdersPerDistrict pre-loaded orders so they never collide with loaded data.
public class OrderIdAllocator
{
    private const long LoadedOrdersPerDistrict = 3000;

    private readonly int _replicaId;
    private readonly int _numReplicas;
    private readonly ConcurrentDictionary<(long w, long d), long> _seq = new();

    public OrderIdAllocator(int replicaId, int numReplicas)
    {
        _replicaId = replicaId;
        _numReplicas = numReplicas;
    }

    public long Next(long warehouseId, long districtId)
    {
        // localSeq = 0, 1, 2, ... per district (0 on first call, then incrementing).
        long localSeq = _seq.AddOrUpdate((warehouseId, districtId), 0L, (_, v) => v + 1);
        return (LoadedOrdersPerDistrict + 1 + localSeq) * _numReplicas + _replicaId;
    }
}
