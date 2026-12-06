using System;
using System.Buffers.Binary;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using HBaseNet.Utility;
using HBaseNet.Version;

namespace HBaseNet.Region
{
    public class SocketRpcTransport : IRpcTransport
    {
        private Socket _socket;
        public HBaseVersion Profile { get; }

        public SocketRpcTransport(HBaseVersion profile = HBaseVersion.V1X)
        {
            Profile = profile;
        }

        public async Task ConnectAsync(string host, ushort port, int retryCount, CancellationToken token)
        {
            var ipAddress = IPAddress.TryParse(host, out var ip)
                ? ip
                : (await Dns.GetHostEntryAsync(host)).AddressList.FirstOrDefault();
            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            var backoff = TimeSpan.FromMilliseconds(100);
            for (var i = 0; i < retryCount && !token.IsCancellationRequested; i++)
            {
                try
                {
                    await _socket.ConnectAsync(ipAddress, port);
                    return;
                }
                catch (Exception)
                {
                    backoff = await TaskEx.SleepAndIncreaseBackoff(backoff, TimeSpan.FromSeconds(5), token);
                }
            }

            throw new IOException($"Cannot connect to {host}:{port}");
        }

        public async Task SendAsync(byte[] bytes, CancellationToken token)
        {
            using var registration = token.Register(() => _socket?.Dispose());
            var offset = 0;
            while (offset < bytes.Length)
            {
                token.ThrowIfCancellationRequested();
                int sent;
                try
                {
                    sent = await _socket.SendAsync(new ArraySegment<byte>(bytes, offset, bytes.Length - offset), SocketFlags.None);
                }
                catch (Exception e) when (token.IsCancellationRequested && (e is ObjectDisposedException || e is SocketException))
                {
                    throw new OperationCanceledException(token);
                }
                if (sent == 0) throw new IOException("RPC connection closed while writing");
                offset += sent;
            }
        }

        public async Task<byte[]> ReceiveFrameAsync(CancellationToken token)
        {
            var sizeBuf = await ReadExactAsync(4, token);
            return await ReadExactAsync((int)BinaryPrimitives.ReadUInt32BigEndian(sizeBuf), token);
        }

        private async Task<byte[]> ReadExactAsync(int count, CancellationToken token)
        {
            using var registration = token.Register(() => _socket?.Dispose());
            var buf = new byte[count];
            var offset = 0;
            while (offset < count)
            {
                token.ThrowIfCancellationRequested();
                int read;
                try
                {
                    read = await _socket.ReceiveAsync(new ArraySegment<byte>(buf, offset, count - offset), SocketFlags.None);
                }
                catch (Exception e) when (token.IsCancellationRequested && (e is ObjectDisposedException || e is SocketException))
                {
                    throw new OperationCanceledException(token);
                }
                if (read == 0) throw new IOException("RPC connection closed while reading");
                offset += read;
            }
            return buf;
        }

        public void Dispose()
        {
            _socket?.Dispose();
        }
    }
}
