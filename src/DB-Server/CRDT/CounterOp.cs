using System.Collections.Generic;
using MemoryPack;
using Minerva.DB_Server.Storage;

namespace Minerva.DB_Server.CRDT;

// The set of TPC-C fields modeled as op-based CRDT counters.
public enum CounterField
{
    W_YTD,
    D_YTD,
    C_BALANCE,
    C_YTD_PAYMENT,
    C_PAYMENT_CNT,
    S_YTD,
    S_ORDER_CNT,
    S_REMOTE_CNT,
    S_QUANTITY,
    D_NEXT_O_ID,
}

// A single commutative counter operation. Keys are TPC-C tuples of longs; up to 4 components
// (K0..K3) cover every table (Warehouse=1, District=2, Stock=2, Customer=3). MemoryPackable so it
// rides along inside each batch's TransactionRecord to all replicas.
[MemoryPackable]
public partial class CounterOp
{
    public Database Table { get; set; }
    public CounterField Field { get; set; }
    public long K0 { get; set; }
    public long K1 { get; set; }
    public long K2 { get; set; }
    public long K3 { get; set; }
    public double Delta { get; set; }
}

// A transaction's buffered counter operations (the per-transaction "temp" CRDT layer).
[MemoryPackable]
public partial class OpSet
{
    public List<CounterOp> Ops { get; set; } = [];

    [MemoryPackIgnore]
    public bool IsEmpty => Ops.Count == 0;

    public void Add(Database table, CounterField field, double delta, long k0, long k1 = 0, long k2 = 0, long k3 = 0)
    {
        Ops.Add(new CounterOp { Table = table, Field = field, Delta = delta, K0 = k0, K1 = k1, K2 = k2, K3 = k3 });
    }
}
