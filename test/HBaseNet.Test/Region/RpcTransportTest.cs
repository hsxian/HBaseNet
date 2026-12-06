#nullable disable
using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using HBaseNet.HRpc;
using HBaseNet.Region;
using HBaseNet.Utility;
using HBaseNet.Version;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Region
{
    public class RpcTransportTest
    {
        [Test]
        public async Task BuildInjectsTransportAndSendsHello()
        {
            var transport = new FakeRpcTransport();
            using (var client = new RegionClient("localhost", 16020, RegionType.ClientService, transport))
            {
                var built = await client.Build(1, CancellationToken.None);

                Assert.That(built, Is.Not.Null);
                Assert.That(transport.Sent.Count, Is.EqualTo(1));
                Assert.That(transport.Sent.ElementAt(0).Take(6).ToArray(), Is.EqualTo("HBas\x00\x50".ToUtf8Bytes()));
            }
        }

        [Test]
        public async Task BuildUsesInjectedHeaderAdapter()
        {
            var transport = new FakeRpcTransport();
            using (var client = new RegionClient("localhost", 16020, RegionType.ClientService, transport, new StubHeaderAdapter()))
            {
                await client.Build(1, CancellationToken.None);

                Assert.That(transport.Sent.ElementAt(0), Is.EqualTo(new byte[] { 1, 2, 3 }));
            }
        }

        [Test]
        public async Task SendRpcKeepsFrameLayoutInRegionClient()
        {
            var transport = new FakeRpcTransport();
            using (var client = new RegionClient("localhost", 16020, RegionType.ClientService, transport))
            {
                await client.Build(1, CancellationToken.None);
                var call = NewCall();
                await SendRpc(client, call);

                var frame = transport.Sent.ElementAt(1);
                Assert.That(BinaryPrimitives.ReadUInt32BigEndian(frame), Is.EqualTo((uint)frame.Length - 4));
                var headerLen = frame[4];
                var header = new RequestHeader();
                header.MergeFrom(frame.Skip(5).Take(headerLen).ToArray());
                Assert.That(header.CallId, Is.EqualTo(call.CallId));
                Assert.That(header.MethodName, Is.EqualTo("Get"));

                var (_, nb) = ProtoBufEx.DecodeVarint(frame.Skip(5 + headerLen).ToArray());
                var payload = frame.Skip(5 + headerLen + nb).ToArray();
                Assert.That(payload, Is.EqualTo(call.Serialize()));
            }
        }

        [Test]
        public async Task ReceiveRpcRoutesByCallId()
        {
            var transport = new FakeRpcTransport();
            using (var client = new RegionClient("localhost", 16020, RegionType.ClientService, transport))
            {
                await client.Build(1, CancellationToken.None);
                var call = NewCall();
                await SendRpc(client, call);
                transport.Incoming.Enqueue(ResponseFrame(call.CallId, new GetResponse { Result = new Pb.Result() }));

                var result = await client.GetRPCResult(call.CallId);

                Assert.That(result.Error, Is.Null);
                Assert.That(result.CallId, Is.EqualTo(call.CallId));
                Assert.That(result.Msg, Is.TypeOf<GetResponse>());
            }
        }

        [Test]
        public async Task UnknownCallIdDoesNotCreatePoisonKey()
        {
            var transport = new FakeRpcTransport();
            using (var client = new RegionClient("localhost", 16020, RegionType.ClientService, transport))
            {
                await client.Build(1, CancellationToken.None);
                transport.Incoming.Enqueue(ResponseFrame(999, new GetResponse()));
                await Task.Delay(150);

                var dict = (ConcurrentDictionary<uint, RPCResult>)typeof(RegionClient)
                    .GetField("_idResultDict", BindingFlags.Instance | BindingFlags.NonPublic)
                    .GetValue(client);
                Assert.That(dict.ContainsKey(0), Is.False);
            }
        }

        [Test]
        public async Task GetRpcResultTimesOutWithoutSocket()
        {
            var transport = new FakeRpcTransport();
            using (var client = new RegionClient("localhost", 16020, RegionType.ClientService, transport)
            {
                TimeOut = TimeSpan.FromMilliseconds(100)
            })
            {
                await client.Build(1, CancellationToken.None);
                var call = NewCall();
                await SendRpc(client, call);

                var result = await client.GetRPCResult(call.CallId);

                Assert.That(result.Error, Is.TypeOf<TimeoutException>());
            }
        }

        private static GetCall NewCall()
        {
            return new GetCall("student", "1")
            {
                Info = new HBaseNet.Region.RegionInfo(0, null, null, "student,,1".ToUtf8Bytes(), null)
            };
        }

        private static async Task SendRpc(RegionClient client, ICall call)
        {
            call.CallId = 1;
            var type = typeof(RegionClient).Assembly.GetType("HBaseNet.Region.RPCSend");
            var send = Activator.CreateInstance(type, true);
            type.GetProperty("RPC").SetValue(send, call);
            type.GetProperty("QueueTime").SetValue(send, DateTime.Now);
            var method = typeof(RegionClient).GetMethod("SendRPC", BindingFlags.Instance | BindingFlags.NonPublic);
            await (Task<bool>)method.Invoke(client, new object[] { send, CancellationToken.None });
        }

        private static byte[] ResponseFrame(uint callId, IMessage msg)
        {
            var header = new ResponseHeader { CallId = callId }.ToByteArray();
            var headerLen = ProtoBufEx.EncodeVarint((ulong)header.Length);
            var payload = msg.ToByteArray();
            var payloadLen = ProtoBufEx.EncodeVarint((ulong)payload.Length);
            var body = new byte[headerLen.Length + header.Length + payloadLen.Length + payload.Length];
            headerLen.CopyTo(body, 0);
            header.CopyTo(body, headerLen.Length);
            payloadLen.CopyTo(body, headerLen.Length + header.Length);
            payload.CopyTo(body, headerLen.Length + header.Length + payloadLen.Length);
            return body;
        }

        private class StubHeaderAdapter : IConnectionHeaderAdapter
        {
            public AuthProfile Profile => AuthProfile.Simple;
            public byte[] Build(RegionType type, string effectiveUser) => new byte[] { 1, 2, 3 };
        }

        private class FakeRpcTransport : IRpcTransport
        {
            public HBaseVersion Profile => HBaseVersion.V1X;
            public ConcurrentQueue<byte[]> Incoming { get; } = new ConcurrentQueue<byte[]>();
            public ConcurrentQueue<byte[]> Sent { get; } = new ConcurrentQueue<byte[]>();

            public Task ConnectAsync(string host, ushort port, int retryCount, CancellationToken token)
            {
                return Task.CompletedTask;
            }

            public Task SendAsync(byte[] bytes, CancellationToken token)
            {
                Sent.Enqueue(bytes);
                return Task.CompletedTask;
            }

            public async Task<byte[]> ReceiveFrameAsync(CancellationToken token)
            {
                while (!token.IsCancellationRequested)
                {
                    if (Incoming.TryDequeue(out var frame)) return frame;
                    await Task.Delay(10, token);
                }
                throw new OperationCanceledException(token);
            }

            public void Dispose()
            {
            }
        }
    }
}
