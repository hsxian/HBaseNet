namespace HBaseNet.Const
{
    public static class ProtocolConstants
    {
        public const string HBaseRoot = "/hbase";
        public const string MasterZNode = "/master";
        public const string MetaZNode = "/meta-region-server";
        public const string MetaTableName = "hbase:meta";
        public const string MetaRegionName = "hbase:meta,,1";
        public const string MetaNamespace = "hbase";
        public const string MetaQualifier = "meta";
        public const string RegionInfoQualifier = "regioninfo";
        public const string ServerQualifier = "server";
        public const string DefaultEffectiveUser = "root";
        public const string DefaultFamily = "info";
        public const string DefaultNamespace = "default";
        public const string JavaFilterPrefix = "org.apache.hadoop.hbase.filter.";
        public const string JavaCodecClass = "org.apache.hadoop.hbase.codec.KeyValueCodec";
        public const string SimpleAuthMagic = "HBas\x00\x50";

        public static class Rpc
        {
            public const string Get = "Get";
            public const string Mutate = "Mutate";
            public const string Multi = "Multi";
            public const string Scan = "Scan";
            public const string BulkLoadHFile = "BulkLoadHFile";
            public const string CreateTable = "CreateTable";
            public const string DeleteTable = "DeleteTable";
            public const string DisableTable = "DisableTable";
            public const string EnableTable = "EnableTable";
            public const string GetClusterStatus = "GetClusterStatus";
            public const string GetTableNames = "GetTableNames";
            public const string GetProcedureResult = "getProcedureResult";
        }

        public static class ColumnFamilyOption
        {
            public const string Versions = "VERSIONS";
            public const string Ttl = "TTl";
            public const string MinVersions = "MIN_VERSIONS";
            public const string KeepDeletedCells = "KEEP_DELETED_CELLS";
            public const string BlockSize = "BLOCKSIZE";
            public const string Compression = "COMPRESSION";
            public const string BlockCache = "BLOCKCACHE";
            public const string BloomFilter = "BLOOMFILTER";
            public const string ReplicationScope = "REPLICATION_SCOPE";
            public const string DataBlockEncoding = "DATA_BLOCK_ENCODING";
        }

        public static class EnumValue
        {
            public const string None = "NONE";
            public const string Lzo = "LZO";
            public const string Gz = "GZ";
            public const string Snappy = "SNAPPY";
            public const string Lz4 = "LZ4";
            public const string Bzip2 = "BZIP2";
            public const string Zstd = "ZSTD";
            public const string False = "FALSE";
            public const string True = "TRUE";
            public const string Ttl = "TTL";
            public const string Row = "ROW";
            public const string RowCol = "ROWCOl";
            public const string Prefix = "PREFIX";
            public const string Diff = "DIFF";
            public const string FastDiff = "FAST_DIFF";
            public const string RowIndexV1 = "ROW_INDEX_V1";
            public const string ClientService = "ClientService";
            public const string MasterService = "MasterService";
        }

        public static class Version
        {
            public const string V1X = "1.x";
        }

        public static class Auth
        {
            public const string Simple = "simple";
        }

        public static class Regex
        {
            public const string Utf8 = "UTF-8";
            public const string Java = "JAVA";
            public const string Joni = "JONI";
        }

        public static class JavaException
        {
            public const string FailedSanityCheck = "org.apache.hadoop.hbase.exceptions.FailedSanityCheckException";
            public const string NotServingRegion = "org.apache.hadoop.hbase.NotServingRegionException";
            public const string RegionMoved = "org.apache.hadoop.hbase.exceptions.RegionMovedException";
            public const string RegionOpening = "org.apache.hadoop.hbase.exceptions.RegionOpeningException";
            public const string PleaseHold = "org.apache.hadoop.hbase.PleaseHoldException";
            public const string CallQueueTooBig = "org.apache.hadoop.hbase.CallQueueTooBigException";
            public const string DoNotRetryIO = "org.apache.hadoop.hbase.DoNotRetryIOException";
            public const string Unknown = "";
        }
    }
}
