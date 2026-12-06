using System;
using HBaseNet.Comparator;
using HBaseNet.HRpc;
using HBaseNet.HRpc.Descriptors;
using HBaseNet.Region;
using HBaseNet.Region.Exceptions;
using HBaseNet.Version;

namespace HBaseNet.Const
{
    public static class WireValue
    {
        public static string Of(RpcMethod method) => method switch
        {
            RpcMethod.Get => ProtocolConstants.Rpc.Get,
            RpcMethod.Mutate => ProtocolConstants.Rpc.Mutate,
            RpcMethod.Multi => ProtocolConstants.Rpc.Multi,
            RpcMethod.Scan => ProtocolConstants.Rpc.Scan,
            RpcMethod.BulkLoadHFile => ProtocolConstants.Rpc.BulkLoadHFile,
            RpcMethod.CreateTable => ProtocolConstants.Rpc.CreateTable,
            RpcMethod.DeleteTable => ProtocolConstants.Rpc.DeleteTable,
            RpcMethod.DisableTable => ProtocolConstants.Rpc.DisableTable,
            RpcMethod.EnableTable => ProtocolConstants.Rpc.EnableTable,
            RpcMethod.GetClusterStatus => ProtocolConstants.Rpc.GetClusterStatus,
            RpcMethod.GetTableNames => ProtocolConstants.Rpc.GetTableNames,
            RpcMethod.GetProcedureResult => ProtocolConstants.Rpc.GetProcedureResult,
            _ => throw new ArgumentOutOfRangeException(nameof(method), method, null)
        };

        public static string Of(ColumnFamilyOption option) => option switch
        {
            ColumnFamilyOption.Versions => ProtocolConstants.ColumnFamilyOption.Versions,
            ColumnFamilyOption.Ttl => ProtocolConstants.ColumnFamilyOption.Ttl,
            ColumnFamilyOption.MinVersions => ProtocolConstants.ColumnFamilyOption.MinVersions,
            ColumnFamilyOption.KeepDeletedCells => ProtocolConstants.ColumnFamilyOption.KeepDeletedCells,
            ColumnFamilyOption.BlockSize => ProtocolConstants.ColumnFamilyOption.BlockSize,
            ColumnFamilyOption.Compression => ProtocolConstants.ColumnFamilyOption.Compression,
            ColumnFamilyOption.BlockCache => ProtocolConstants.ColumnFamilyOption.BlockCache,
            ColumnFamilyOption.BloomFilter => ProtocolConstants.ColumnFamilyOption.BloomFilter,
            ColumnFamilyOption.ReplicationScope => ProtocolConstants.ColumnFamilyOption.ReplicationScope,
            ColumnFamilyOption.DataBlockEncoding => ProtocolConstants.ColumnFamilyOption.DataBlockEncoding,
            _ => throw new ArgumentOutOfRangeException(nameof(option), option, null)
        };

        public static string Of(Compression compression) => compression switch
        {
            Compression.NONE => ProtocolConstants.EnumValue.None,
            Compression.LZO => ProtocolConstants.EnumValue.Lzo,
            Compression.GZ => ProtocolConstants.EnumValue.Gz,
            Compression.SNAPPY => ProtocolConstants.EnumValue.Snappy,
            Compression.LZ4 => ProtocolConstants.EnumValue.Lz4,
            Compression.BZIP2 => ProtocolConstants.EnumValue.Bzip2,
            Compression.ZSTD => ProtocolConstants.EnumValue.Zstd,
            _ => throw new ArgumentOutOfRangeException(nameof(compression), compression, null)
        };

        public static string Of(KeepDeletedCells cells) => cells switch
        {
            KeepDeletedCells.FALSE => ProtocolConstants.EnumValue.False,
            KeepDeletedCells.TRUE => ProtocolConstants.EnumValue.True,
            KeepDeletedCells.TTL => ProtocolConstants.EnumValue.Ttl,
            _ => throw new ArgumentOutOfRangeException(nameof(cells), cells, null)
        };

        public static string Of(BloomFilter filter) => filter switch
        {
            BloomFilter.ROW => ProtocolConstants.EnumValue.Row,
            BloomFilter.ROWCOl => ProtocolConstants.EnumValue.RowCol,
            _ => throw new ArgumentOutOfRangeException(nameof(filter), filter, null)
        };

        public static string Of(DataBlockEncoding encoding) => encoding switch
        {
            DataBlockEncoding.NONE => ProtocolConstants.EnumValue.None,
            DataBlockEncoding.PREFIX => ProtocolConstants.EnumValue.Prefix,
            DataBlockEncoding.DIFF => ProtocolConstants.EnumValue.Diff,
            DataBlockEncoding.FAST_DIFF => ProtocolConstants.EnumValue.FastDiff,
            DataBlockEncoding.ROW_INDEX_V1 => ProtocolConstants.EnumValue.RowIndexV1,
            _ => throw new ArgumentOutOfRangeException(nameof(encoding), encoding, null)
        };

        public static string Of(RegionType type) => type switch
        {
            RegionType.ClientService => ProtocolConstants.EnumValue.ClientService,
            RegionType.MasterService => ProtocolConstants.EnumValue.MasterService,
            _ => throw new ArgumentOutOfRangeException(nameof(type), type, null)
        };

        public static string Of(HBaseVersion version) => version switch
        {
            HBaseVersion.V1X => ProtocolConstants.Version.V1X,
            _ => throw new ArgumentOutOfRangeException(nameof(version), version, null)
        };

        public static string Of(AuthProfile profile) => profile switch
        {
            AuthProfile.Simple => ProtocolConstants.Auth.Simple,
            _ => throw new ArgumentOutOfRangeException(nameof(profile), profile, null)
        };

        public static string Of(RegexEngine engine) => engine switch
        {
            RegexEngine.Java => ProtocolConstants.Regex.Java,
            RegexEngine.Joni => ProtocolConstants.Regex.Joni,
            _ => throw new ArgumentOutOfRangeException(nameof(engine), engine, null)
        };

        public static string Of(RegexCharset charset) => charset switch
        {
            RegexCharset.Utf8 => ProtocolConstants.Regex.Utf8,
            _ => throw new ArgumentOutOfRangeException(nameof(charset), charset, null)
        };

        public static string Of(JavaException exception) => exception switch
        {
            JavaException.FailedSanityCheck => ProtocolConstants.JavaException.FailedSanityCheck,
            JavaException.NotServingRegion => ProtocolConstants.JavaException.NotServingRegion,
            JavaException.RegionMoved => ProtocolConstants.JavaException.RegionMoved,
            JavaException.RegionOpening => ProtocolConstants.JavaException.RegionOpening,
            JavaException.PleaseHold => ProtocolConstants.JavaException.PleaseHold,
            JavaException.CallQueueTooBig => ProtocolConstants.JavaException.CallQueueTooBig,
            JavaException.DoNotRetryIO => ProtocolConstants.JavaException.DoNotRetryIO,
            JavaException.Unknown => ProtocolConstants.JavaException.Unknown,
            _ => throw new ArgumentOutOfRangeException(nameof(exception), exception, null)
        };
    }
}
