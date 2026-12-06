#nullable disable
using System;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using HBaseNet.Region;
using NUnit.Framework;

namespace HBaseNet.Test.Region
{
    public class SocketRpcTransportTest
    {
        [Test]
        public async Task ReceiveFrameHonorsCancellation()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            using (var transport = new SocketRpcTransport())
            {
                try
                {
                    await transport.ConnectAsync("127.0.0.1", (ushort)((IPEndPoint)listener.LocalEndpoint).Port,
                        1, CancellationToken.None);
                    using (var server = await listener.AcceptTcpClientAsync())
                    using (var cts = new CancellationTokenSource(200))
                    {
                        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                            await transport.ReceiveFrameAsync(cts.Token));
                    }
                }
                finally
                {
                    listener.Stop();
                }
            }
        }

        [Test]
        public async Task ReceiveFrameReadsPartialFrames()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            using (var transport = new SocketRpcTransport())
            {
                try
                {
                    await transport.ConnectAsync("127.0.0.1", (ushort)((IPEndPoint)listener.LocalEndpoint).Port,
                        1, CancellationToken.None);
                    using (var server = await listener.AcceptTcpClientAsync())
                    {
                        var payload = new byte[] { 1, 2, 3, 4, 5 };
                        var frame = new byte[4 + payload.Length];
                        BinaryPrimitives.WriteUInt32BigEndian(frame, (uint)payload.Length);
                        payload.CopyTo(frame, 4);
                        await server.Client.SendAsync(new ArraySegment<byte>(frame, 0, 3), SocketFlags.None);
                        await Task.Delay(20);
                        await server.Client.SendAsync(new ArraySegment<byte>(frame, 3, frame.Length - 3), SocketFlags.None);

                        var received = await transport.ReceiveFrameAsync(CancellationToken.None);
                        Assert.That(received, Is.EqualTo(payload));
                    }
                }
                finally
                {
                    listener.Stop();
                }
            }
        }
    }
}
