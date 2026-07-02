using System;
using System.IO;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DotNext.Net.Cluster.Consensus.Raft.StateMachine;
using Microsoft.Extensions.Logging;

namespace Minerva.DB_Server.Network;


public class ServerSender
{
    private string _serverAddr;
    private readonly int _serverPort;
    private readonly TcpClient[] _tcpClients;
    private readonly Stream[] _networkStreams;


    public bool Active = false;

    private CancellationTokenSource _cts = new();
    private readonly ILogger _logger = LoggerManager.GetLogger();


    public ServerSender(string serverAddress, int port)
    {
        _serverAddr = serverAddress;
        _serverPort = port + Consts.Network.SERVER_MSG_PORT_OFFSET;



        _tcpClients = new TcpClient[Enum.GetValues<ServerMessageTypes>().Length];
        _networkStreams = new Stream[Enum.GetValues<ServerMessageTypes>().Length];


        foreach (var enumValue in Enum.GetValues<ServerMessageTypes>())
        {
            _tcpClients[(int)enumValue] = new TcpClient()
            {
                NoDelay = true
            };
        }
    }

    public async Task ConnectAsync()
    {

        foreach (var t in Enum.GetValues<ServerMessageTypes>())
        {
            int retryCount = 0;
            const int maxRetries = 5;

            while (retryCount < maxRetries)
            {
                try
                {
                    if (!_tcpClients[(int)t].Connected)
                    {
                        await _tcpClients[(int)t].ConnectAsync(_serverAddr, _serverPort, _cts.Token);
                    }

                    _networkStreams[(int)t] = _tcpClients[(int)t].GetStream();
                    await _networkStreams[(int)t].WriteAsync(new byte[] { (byte)t }, _cts.Token);
                    var buffer = new byte[1];
                    await _networkStreams[(int)t].ReadExactlyAsync(buffer, 0, 1, _cts.Token);

                    if (buffer[0] != (byte)t)
                    {
                        throw new Exception($"Acknowledgement mismatch");
                    }

                    break; // Handshake successful
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogError(ex, "Failed to establish stream of type {StreamType} with server {Address}:{Port} (attempt {Attempt}/{Max})", t, _serverAddr, _serverPort, retryCount + 1, maxRetries);
                    _networkStreams[(int)t]?.Dispose();
                    _tcpClients[(int)t] = new TcpClient { NoDelay = true };
                    retryCount++;
                    Thread.Sleep(1000); // Wait before retrying
                }
            }

            if (retryCount == maxRetries)
            {
                throw new Exception($"Failed to establish stream of type {t} with server {_serverAddr}:{_serverPort} after {maxRetries} attempts.");
            }
        }

        Active = true;
    }

    public async Task SendMessage<T>(T message, ServerMessageTypes streamToUse)
    {
        
        try
        {
            using var memoryOwner = ProtoMessageHelper.SerializeToMemoryOwner(message);
            await SendMessageBytes(memoryOwner.Memory, streamToUse);
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("Connection to server {Address}:{Port} canceled", _serverAddr, _serverPort);
            Active = false;
            return;
        }
        catch (IOException)
        {
            _logger.LogWarning("Connection to server {Address}:{Port} closed", _serverAddr, _serverPort);
            Active = false;
            return;
        }   
        catch (Exception ex)
        {
            _logger.LogError("Failed to send message of type {MessageType} to server {Address}:{Port} - {ex.Message} {stacktrace}", typeof(T).Name, _serverAddr, _serverPort, ex.Message, ex.StackTrace);
            throw;
        }
    }


    public async Task SendMessageBytes(ReadOnlyMemory<byte> message, ServerMessageTypes streamToUse)
    {
    
        try
        {
            var stream = _networkStreams[(int)streamToUse];
            await stream.WriteAsync(message, _cts.Token);
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("Connection to server {Address}:{Port} canceled", _serverAddr, _serverPort);
            Active = false;
            // return task completion
        }
        catch (IOException)
        {
            _logger.LogWarning("Connection to server {Address}:{Port} closed", _serverAddr, _serverPort);
            Active = false;
        }   
        catch (Exception ex)
        {
            _logger.LogError("Failed to send message to server {Address}:{Port} - {ex.Message} {stacktrace}", _serverAddr, _serverPort, ex.Message, ex.StackTrace);
            throw;
        }

    }







    public void Dispose()
    {
        _cts.Cancel();
        foreach (var client in _tcpClients)
        {
            client.Close();
            client.Dispose();
        }
    }
}