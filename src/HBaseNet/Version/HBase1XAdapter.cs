using HBaseNet.Const;
using HBaseNet.HRpc;

namespace HBaseNet.Version
{
    public class HBase1XAdapter : IVersionAdapter
    {
        public HBaseVersion Profile => HBaseVersion.V1X;
        public string MasterZNode => ProtocolConstants.MasterZNode;
        public string MetaZNode => ProtocolConstants.MetaZNode;
        public string MetaTableName => ProtocolConstants.MetaTableName;
        public RpcMethod ProcedureStateMethod => RpcMethod.GetProcedureResult;
    }
}
