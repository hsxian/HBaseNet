using System.Linq;
using HBaseNet.Comparator;
using HBaseNet.Const;
using HBaseNet.HRpc;
using HBaseNet.HRpc.Descriptors;
using HBaseNet.Region;
using HBaseNet.Region.Exceptions;
using HBaseNet.Version;
using NUnit.Framework;

namespace HBaseNet.Test.Const
{
    public class WireValueTest
    {
        [TestCase(RpcMethod.Get, "Get")]
        [TestCase(RpcMethod.Mutate, "Mutate")]
        [TestCase(RpcMethod.Multi, "Multi")]
        [TestCase(RpcMethod.Scan, "Scan")]
        [TestCase(RpcMethod.BulkLoadHFile, "BulkLoadHFile")]
        [TestCase(RpcMethod.CreateTable, "CreateTable")]
        [TestCase(RpcMethod.DeleteTable, "DeleteTable")]
        [TestCase(RpcMethod.DisableTable, "DisableTable")]
        [TestCase(RpcMethod.EnableTable, "EnableTable")]
        [TestCase(RpcMethod.GetClusterStatus, "GetClusterStatus")]
        [TestCase(RpcMethod.GetTableNames, "GetTableNames")]
        [TestCase(RpcMethod.GetProcedureResult, "getProcedureResult")]
        public void RpcNamesKeepWireSpelling(RpcMethod method, string expected)
        {
            Assert.That(WireValue.Of(method), Is.EqualTo(expected));
        }

        [TestCase(ColumnFamilyOption.Ttl, "TTl")]
        [TestCase(ColumnFamilyOption.Versions, "VERSIONS")]
        [TestCase(ColumnFamilyOption.MinVersions, "MIN_VERSIONS")]
        [TestCase(ColumnFamilyOption.KeepDeletedCells, "KEEP_DELETED_CELLS")]
        [TestCase(ColumnFamilyOption.BlockSize, "BLOCKSIZE")]
        [TestCase(ColumnFamilyOption.Compression, "COMPRESSION")]
        [TestCase(ColumnFamilyOption.BlockCache, "BLOCKCACHE")]
        [TestCase(ColumnFamilyOption.BloomFilter, "BLOOMFILTER")]
        [TestCase(ColumnFamilyOption.ReplicationScope, "REPLICATION_SCOPE")]
        [TestCase(ColumnFamilyOption.DataBlockEncoding, "DATA_BLOCK_ENCODING")]
        public void ColumnFamilyOptionsKeepWireSpelling(ColumnFamilyOption option, string expected)
        {
            Assert.That(WireValue.Of(option), Is.EqualTo(expected));
        }

        [TestCase(Compression.NONE, "NONE")]
        [TestCase(Compression.LZO, "LZO")]
        [TestCase(Compression.GZ, "GZ")]
        [TestCase(Compression.SNAPPY, "SNAPPY")]
        [TestCase(Compression.LZ4, "LZ4")]
        [TestCase(Compression.BZIP2, "BZIP2")]
        [TestCase(Compression.ZSTD, "ZSTD")]
        public void CompressionValuesKeepWireSpelling(Compression value, string expected)
        {
            Assert.That(WireValue.Of(value), Is.EqualTo(expected));
        }

        [TestCase(KeepDeletedCells.FALSE, "FALSE")]
        [TestCase(KeepDeletedCells.TRUE, "TRUE")]
        [TestCase(KeepDeletedCells.TTL, "TTL")]
        public void KeepDeletedCellsKeepWireSpelling(KeepDeletedCells value, string expected)
        {
            Assert.That(WireValue.Of(value), Is.EqualTo(expected));
        }

        [TestCase(BloomFilter.ROW, "ROW")]
        [TestCase(BloomFilter.ROWCOl, "ROWCOl")]
        public void BloomFiltersKeepWireSpelling(BloomFilter value, string expected)
        {
            Assert.That(WireValue.Of(value), Is.EqualTo(expected));
        }

        [TestCase(DataBlockEncoding.NONE, "NONE")]
        [TestCase(DataBlockEncoding.PREFIX, "PREFIX")]
        [TestCase(DataBlockEncoding.DIFF, "DIFF")]
        [TestCase(DataBlockEncoding.FAST_DIFF, "FAST_DIFF")]
        [TestCase(DataBlockEncoding.ROW_INDEX_V1, "ROW_INDEX_V1")]
        public void DataBlockEncodingsKeepWireSpelling(DataBlockEncoding value, string expected)
        {
            Assert.That(WireValue.Of(value), Is.EqualTo(expected));
        }

        [TestCase(RegionType.ClientService, "ClientService")]
        [TestCase(RegionType.MasterService, "MasterService")]
        public void ServiceNamesKeepWireSpelling(RegionType value, string expected)
        {
            Assert.That(WireValue.Of(value), Is.EqualTo(expected));
        }

        [Test]
        public void ProfilesKeepWireSpelling()
        {
            Assert.That(WireValue.Of(HBaseVersion.V1X), Is.EqualTo("1.x"));
            Assert.That(WireValue.Of(AuthProfile.Simple), Is.EqualTo("simple"));
        }

        [Test]
        public void RegexOptionsKeepWireSpelling()
        {
            Assert.That(WireValue.Of(RegexCharset.Utf8), Is.EqualTo("UTF-8"));
            Assert.That(WireValue.Of(RegexEngine.Java), Is.EqualTo("JAVA"));
            Assert.That(WireValue.Of(RegexEngine.Joni), Is.EqualTo("JONI"));
        }

        [Test]
        public void JavaExceptionsKeepWireSpelling()
        {
            Assert.That(WireValue.Of(JavaException.PleaseHold), Is.EqualTo("org.apache.hadoop.hbase.PleaseHoldException"));
            Assert.That(WireValue.Of(JavaException.Unknown), Is.EqualTo(""));
        }

        [Test]
        public void ColumnFamilySchemaUsesOriginalTtlKey()
        {
            var schema = new ColumnFamily("info").ToPbSchema();

            Assert.That(schema.Attributes.Any(t => t.First.ToStringUtf8() == "TTl"), Is.True);
        }
    }
}
