namespace HBaseNet.Version
{
    public class HBase1XAdapter : IVersionAdapter
    {
        public string Profile => "1.x";
        public string MasterZNode => "/master";
        public string MetaZNode => "/meta-region-server";
        public string MetaTableName => "hbase:meta";
        public string ProcedureStateMethod => "getProcedureResult";
    }
}
