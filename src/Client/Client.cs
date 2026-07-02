using System;
using System.Threading.Tasks;
using System.Collections.Generic;
using System.Net.Http;
using System.Threading;
using System.Net.Sockets;
using System.IO.Pipelines;
using Minerva.DB_Server.Network;
using Minerva.DB_Server.Network.Protos;
using System.Collections.Concurrent;
using DotNext;
using System.IO;
using ProtoBuf;
using System.Buffers;
using DotNext.Buffers;
using DotNext.Diagnostics;
using MemoryPack.Streaming;

#pragma warning disable DOTNEXT001 

namespace Minerva.Client;


public class ClientResponseHandler : IReceivedRequestHandler<TxResult>
{

    ConcurrentDictionary<uint, TaskCompletionSource<TxResult>> _pendingRequests;

    public ClientResponseHandler(ConcurrentDictionary<uint, TaskCompletionSource<TxResult>> pendingRequests)
    {
        _pendingRequests = pendingRequests;
    }


    public void HandleMessage(TxResult message)
    {
        ArgumentNullException.ThrowIfNull(message);


        if (_pendingRequests.TryRemove(message.SeqId, out var tcs))
        {
            tcs.SetResult(message);
        }
        else
        {
            throw new InvalidOperationException($"No pending request found for SeqId {message.SeqId}");
        }

    }
}





public class Client : IDisposable
{
    private string _serverAddr;
    private readonly int _serverPort;
    private readonly TcpClient _tcpClient;
    private Stream _networkStream;
    private CancellationTokenSource _cts = new();
    public ConcurrentDictionary<uint, TaskCompletionSource<TxResult>> PendingRequests = new();
    private readonly SemaphoreSlim _writeLock = new(1, 1);

    public Client(string serverAddress, int serverPort)
    {
        _serverAddr = serverAddress;
        _serverPort = serverPort;

        _tcpClient = new TcpClient
        {
            NoDelay = true
        };
    }

    public async Task ConnectAsync()
    {
        for (int i = 0; i < 300; i++)
        {
            try
            {
                await _tcpClient.ConnectAsync(_serverAddr, _serverPort, _cts.Token).ConfigureAwait(false);
                break;
            }
            catch (Exception)
            {
                //Console.Write("\rConnecting to server {0}:{1}, attempt {2}/300", _serverAddr, _serverPort, i + 1);

                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(2), _cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
            }
        }

        if (!_tcpClient.Connected)
        {
            throw new InvalidOperationException($"Failed to connect to server {_serverAddr}:{_serverPort} after 300 seconds");
        }


        _networkStream = _tcpClient.GetStream();

        var responseHandler = new ClientResponseHandler(PendingRequests);


        // Start background message processing
        var responseProcessingTask = Task.Run(async () =>
        {

            MessageProcessorGeneric<TxResult> messageProcessor = new(_networkStream, responseHandler);

            try
            {
                await messageProcessor.ProcessMessagesAsync(_cts.Token).ConfigureAwait(false);
            }
            catch (IOException)
            {
                return; // Stream was closed, exit the loop
            }

            catch (Exception ex)
            {
                Console.WriteLine($"Error when processing: {ex.Message}, {ex.StackTrace}");
            }
            finally
            {
                await messageProcessor.CompleteAsync().ConfigureAwait(false);
            }

        }, _cts.Token);

    }

    public async Task SendMessageAsync(ClientRequest message)
    {
        var memoryOwner = ProtoMessageHelper.SerializeToMemoryOwner(message);
        await _writeLock.WaitAsync(_cts.Token).ConfigureAwait(false);
        try
        {
            await _networkStream.WriteAsync(memoryOwner.Memory, _cts.Token).ConfigureAwait(false);
        }
        finally
        {
            _writeLock.Release();
            memoryOwner.Dispose();
        }
    }


    private static uint _nextSeqId = 1;
    public async Task<TxInfo> SendTransaction(TxInfo tx, BenchmarkResult result, int waitTime = 60)
    {
        ClientRequest request = tx.Query;

        request.SeqId = Interlocked.Increment(ref _nextSeqId);

        Interlocked.Increment(ref result.SentTx);

        tx.StartTime = DateTime.Now;
        result.AllTxs.Add(tx);
        try
        {
            var tcs = new TaskCompletionSource<TxResult>();
            PendingRequests[request.SeqId] = tcs;
            await SendMessageAsync(request);
            var res = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(waitTime), _cts.Token);
            tx.Result = res;
            tx.EndTime = DateTime.Now;
        }
        catch (OperationCanceledException)
        {
            tx.Result = new TxResult
            {
                Executed = false,
            };
        }
        catch (TimeoutException)
        {
            tx.Result = new TxResult
            {
                Executed = false,
            };
        }
        catch (ObjectDisposedException)
        {
            Console.WriteLine($"Connection to server {_serverAddr}:{_serverPort} was lost, closing client");
            return null;
        }
        catch (IOException)
        {
            Console.WriteLine($"Connection to server {_serverAddr}:{_serverPort} was lost, closing client");
            return null;
        }
        
        catch (Exception e)
        {
            var errMsg = e.Message;
            Interlocked.Increment(ref result.FailedTx);
            tx.Result = new TxResult
            {
                Executed = false,
                TxResultStr = $"Failed to send Tx {errMsg}"
            };

            Console.WriteLine($"Error running transaction to server {_serverAddr}:{_serverPort}: {errMsg} {e.StackTrace}");
        }



        return tx;

    }

    /// <summary>
    /// Dispatches a transaction without blocking the caller. The request write is
    /// serialized via the per-connection write lock; the response is awaited on a
    /// continuation that records Result/EndTime. Used by the open-loop rate runner.
    /// </summary>
    public void SendTransactionFireAndForget(TxInfo tx, BenchmarkResult result, int waitTime = 60)
    {
        ClientRequest request = tx.Query;
        request.SeqId = Interlocked.Increment(ref _nextSeqId);
        Interlocked.Increment(ref result.SentTx);
        tx.StartTime = DateTime.Now;
        result.AllTxs.Add(tx);

        _ = SendAndAwaitAsync(tx, request, result, waitTime);
    }

    private async Task SendAndAwaitAsync(TxInfo tx, ClientRequest request, BenchmarkResult result, int waitTime)
    {
        var tcs = new TaskCompletionSource<TxResult>();
        PendingRequests[request.SeqId] = tcs;
        try
        {
            await SendMessageAsync(request).ConfigureAwait(false);
            var res = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(waitTime), _cts.Token).ConfigureAwait(false);
            tx.Result = res;
            tx.EndTime = DateTime.Now;
        }
        catch (OperationCanceledException)
        {
            PendingRequests.TryRemove(request.SeqId, out _);
            tx.Result = new TxResult { Executed = false };
        }
        catch (TimeoutException)
        {
            PendingRequests.TryRemove(request.SeqId, out _);
            tx.Result = new TxResult { Executed = false };
        }
        catch (Exception e)
        {
            PendingRequests.TryRemove(request.SeqId, out _);
            Interlocked.Increment(ref result.FailedTx);
            tx.Result = new TxResult { Executed = false, TxResultStr = $"Failed to send Tx {e.Message}" };
        }
    }


    public override string ToString()
    {
        return $"Server address {_serverAddr}:{_serverPort}";
    }

    public void Dispose()
    {

        _cts.Cancel();
        _cts.Dispose();
        _networkStream.Close();
        _tcpClient.Close();
        GC.SuppressFinalize(this);

    }
}


public class Cluster
{
    public List<Client> Servers { get; set; } = [];

    public Cluster(BenchmarkConfig config)
    {

        foreach (var server in config.Servers)
        {
            string[] parts = server.Split(':');
            if (parts.Length != 2 || !int.TryParse(parts[1], out int port))
            {
                throw new ArgumentException($"Invalid server address format: {server}");
            }

            Servers.Add(new Client(parts[0], port));
        }

        foreach (var server in Servers)
        {
            try
            {
                server.ConnectAsync().Wait();
            }
            catch (Exception)
            {
                throw new InvalidOperationException($"Failed to connect to server: {server}");
            }
        }
    }


    public void Dispose()
    {
        Parallel.ForEach(Servers, server =>
            server.Dispose());
    }
}