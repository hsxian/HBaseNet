using HBaseNet.HRpc;

namespace HBaseNet.Version
{
    public interface IVersionAdapter
    {
        HBaseVersion Profile { get; }
        string MasterZNode { get; }
        string MetaZNode { get; }
        string MetaTableName { get; }
        RpcMethod ProcedureStateMethod { get; }
    }
}
