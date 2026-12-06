using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using HBaseNet.HRpc;

namespace HBaseNet
{
    internal interface IRegionRpcClient
    {
        Task<TResponse> SendRPCToRegion<TResponse>(ICall rpc, CancellationToken? token) where TResponse : class, IMessage;
    }
}
