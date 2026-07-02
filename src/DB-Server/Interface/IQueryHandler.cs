using System.Threading;
using System.Threading.Tasks;
using Minerva.DB_Server.Network.Protos;

namespace Minerva.DB_Server.Interface;

public interface IQueryHandler
{
    Task<(bool executed, string result)> ReceivedQuery(ClientRequest query, CancellationToken ct = default);
    void NotifyTransactionCommitted(int tid, bool executed = false, string result = null);
    void SaveStorageToDisk();
}
