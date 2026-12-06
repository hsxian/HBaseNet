using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using HBaseNet.Const;
using HBaseNet.HRpc;
using HBaseNet.Logging;
using HBaseNet.Region.Exceptions;
using HBaseNet.Utility;
using Microsoft.Extensions.Logging;
using Pb;

namespace HBaseNet.Region
{
    public class RegionClient : IDisposable
    {
        private int _callId;
        public string Host { get; }
        public ushort Port { get; }
        public RegionType Type { get; }
        private readonly IRpcTransport _transport;
        private readonly IConnectionHeaderAdapter _headerAdapter;
        private readonly ILogger<RegionClient> _logger;
        private ConcurrentDictionary<uint, RPCResult> _idResultDict;
        private ConcurrentDictionary<uint, RPCSend> _idRPCDict;
        private BlockingCollection<RPCSend> _rpcQueue;
        public TimeSpan TimeOut { get; set; } = TimeSpan.FromSeconds(30);
        public int CallQueueSize { get; set; } = 150;
        public string EffectiveUser { get; set; } = ConstString.DefaultEffectiveUser;
        private CancellationTokenSource _defaultCancellationSource;
        public bool IsInvalid { get; set; }
        public RegionClient(string host, ushort port, RegionType type, IRpcTransport transport = null,
            IConnectionHeaderAdapter headerAdapter = null)
        {
            _logger = HBaseConfig.Instance.LoggerFactory?.CreateLogger<RegionClient>() ?? new DebugLogger<RegionClient>();
            Host = host;
            Port = port;
            Type = type;
            _transport = transport ?? new SocketRpcTransport();
            _headerAdapter = headerAdapter ?? new SimpleConnectionHeaderAdapter();
            _rpcQueue = new BlockingCollection<RPCSend>(CallQueueSize);
            _idResultDict = new ConcurrentDictionary<uint, RPCResult>();
            _idRPCDict = new ConcurrentDictionary<uint, RPCSend>();
            _defaultCancellationSource = new CancellationTokenSource();
        }

        private int GetNextCallId()
        {
            return Interlocked.Increment(ref _callId);
        }

        public async Task<RegionClient> Build(int retryCount, CancellationToken token)
        {
            await _transport.ConnectAsync(Host, Port, retryCount, token);
            _logger.LogInformation($"Connect to the RegionServer({Type}) at {Host}:{Port}");
            if (false == await SendHello(Type, token)) return null;
            ProcessRPCs();
            ReceiveRPCs();
            return this;
        }
        public async Task QueueRPC(ICall rpc)
        {
            rpc.CallId = (uint)GetNextCallId();
            var send = new RPCSend
            {
                RPC = rpc
            };
            while (_rpcQueue.TryAdd(send) == false)
            {
                await Task.Delay(1);
            }

            send.QueueTime = DateTime.Now;
        }
        private void ProcessRPCs()
        {
            Task.Factory.StartNew(async () =>
            {
                while (_defaultCancellationSource.IsCancellationRequested == false)
                {
                    await Task.Delay(10);
                    while (_rpcQueue.TryTake(out var rpc))
                    {
                        //TODO:CancellationToken
                        await SendRPC(rpc, _defaultCancellationSource.Token);
                    }
                }
            }, TaskCreationOptions.LongRunning);
        }

        private void ReceiveRPCs()
        {
            Task.Factory.StartNew(async () =>
            {
                while (_defaultCancellationSource.IsCancellationRequested == false)
                {
                    try
                    {
                        var res = await ReceiveRPC(_defaultCancellationSource.Token);
                        if (res.CallId == 0)
                        {
                            await Task.Delay(1, _defaultCancellationSource.Token);
                            continue;
                        }
                        _idResultDict.TryAdd(res.CallId, res);
                    }
                    catch (Exception e)
                    {
                        if (!_defaultCancellationSource.IsCancellationRequested)
                        {
                            _logger.LogError(e, "Receive RPC failed");
                            IsInvalid = true;
                        }
                        break;
                    }
                }
            }, TaskCreationOptions.LongRunning);
        }

        public async Task<RPCResult> GetRPCResult(uint callId)
        {
            RPCResult result = null;
            do
            {
                if (_idResultDict.TryRemove(callId, out var res))
                {
                    result = res;
                    break;
                }

                if (_idRPCDict.TryGetValue(callId, out var rpc))
                {
                    if ((DateTime.Now - rpc.QueueTime) > TimeOut)
                    {
                        while (_idRPCDict.ContainsKey(callId))
                        {
                            _idRPCDict.TryRemove(callId, out _);
                        }

                        result = new RPCResult
                        {
                            CallId = callId,
                            Error = new TimeoutException($"RPC ({rpc.RPC.Name}) waiting time out({TimeOut}),the client will no longer wait.")
                        };
                        _logger.LogError(result.Error.Message);
                        break;
                    }
                }

                await Task.Delay(1);
            } while (_defaultCancellationSource.IsCancellationRequested == false);
            return result;
        }

        private async Task<bool> SendHello(RegionType type, CancellationToken token)
        {
            await _transport.SendAsync(_headerAdapter.Build(type, EffectiveUser), token);
            return true;
        }

        private async Task<bool> SendRPC(RPCSend send, CancellationToken token)
        {
            var reqHeader = new RequestHeader
            {
                CallId = send.RPC.CallId,
                MethodName = send.RPC.Name,
                RequestParam = true
            };

            while (_idRPCDict.ContainsKey(send.RPC.CallId) == false)
            {
                _idRPCDict.TryAdd(send.RPC.CallId, send);
            }

            var payload = send.RPC.Serialize();

            var payloadLen = ProtoBufEx.EncodeVarint((ulong)payload.Length);

            var headerData = reqHeader.ToByteArray();

            var buf = new byte[4 + 1 + headerData.Length + Math.Max(1, payloadLen.Length) + payload.Length];
            BinaryPrimitives.WriteUInt32BigEndian(buf, (uint)(buf.Length - 4));
            buf[4] = (byte)headerData.Length;
            headerData.CopyTo(buf, 5);
            payloadLen.CopyTo(buf, 5 + headerData.Length);
            payload.CopyTo(buf, 5 + headerData.Length + payloadLen.Length);
            await _transport.SendAsync(buf, token);
            return true;
        }

        private async Task<RPCResult> ReceiveRPC(CancellationToken token)
        {
            var result = new RPCResult();
            var buf = await _transport.ReceiveFrameAsync(token);

            var resp = new ResponseHeader();
            var (respLen, nb) = ProtoBufEx.DecodeVarint(buf);
            buf = buf[nb..];
            try
            {
                resp.MergeFrom(buf[..(int)respLen]);
                buf = buf[(int)respLen..];
            }
            catch (Exception e)
            {
                _logger.LogError(e, $"Failed to deserialize the response header from length :{respLen}.");
                result.Error = e;
                return result;
            }

            if (resp.CallId == 0)
            {
                result.Error = new Exception("Response doesn't have a call ID");
                _logger.LogError(result.Error.Message);
                Dispose();
                return result;
            }


            if (_idRPCDict.ContainsKey(resp.CallId) == false)
            {
                var msg = $"Not the callId we expected: {resp.CallId}.{string.Join(",", _idRPCDict.Keys)}";
                _logger.LogError(msg);
                result.Error = new Exception(msg);
                return result;
            }

            ICall rpc;
            do
            {
                _idRPCDict.TryRemove(resp.CallId, out var p);
                rpc = p.RPC;
            } while (rpc == null);


            if (resp.Exception != null)
            {
                ProcessRPCResultException(result, resp.Exception);
            }
            else
            {
                (respLen, nb) = ProtoBufEx.DecodeVarint(buf);
                var payloadLen = (int)respLen;
                if (nb + payloadLen > buf.Length) throw new IOException("Invalid RPC payload length");
                result.Msg = rpc.ParseResponseFrom(buf[nb..(nb + payloadLen)]);
                buf = buf[(nb + payloadLen)..];
                if (resp.CellBlockMeta != null && buf.Length >= resp.CellBlockMeta.Length)
                {
                    CellBlockCodec.Apply(result.Msg, buf[..(int)resp.CellBlockMeta.Length]);
                }
            }

            result.CallId = resp.CallId;
            return result;
        }

        private void ProcessRPCResultException(RPCResult result, ExceptionResponse exception)
        {
            result.Error = ExceptionRouter.Create(exception);
            _logger.LogError(result.Error.Message);
        }

        public void Dispose()
        {
            _defaultCancellationSource.Cancel();
            IsInvalid = true;
            _transport.Dispose();
        }
    }
}