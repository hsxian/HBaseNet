namespace HBaseNet.Const
{
    public static class ConstString
    {
        public const string RegionInfo = ProtocolConstants.RegionInfoQualifier;
        public const string Server = ProtocolConstants.ServerQualifier;
        public const string FilterPath = ProtocolConstants.JavaFilterPrefix;
        public const string ComparatorPath = ProtocolConstants.JavaFilterPrefix;
        public const string DefaultHBaseRoot = ProtocolConstants.HBaseRoot;
        public const string Master = ProtocolConstants.MasterZNode;
        public const string MetaRegion = ProtocolConstants.MetaZNode;
        public const string DefaultEffectiveUser = ProtocolConstants.DefaultEffectiveUser;
        public const string DefaultFamily = ProtocolConstants.DefaultFamily;
    }
}