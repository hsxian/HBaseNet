using System;
using System.Threading;
using System.Threading.Tasks;
using HBaseNet.Version;

namespace HBaseNet.Region
{
    public interface IRpcTransport : IDisposable
    {
        HBaseVersion Profile { get; }
        Task ConnectAsync(string host, ushort port, int retryCount, CancellationToken token);
        Task SendAsync(byte[] bytes, CancellationToken token);
        Task<byte[]> ReceiveFrameAsync(CancellationToken token);
    }
}
