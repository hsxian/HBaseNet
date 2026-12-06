using Google.Protobuf;
using HBaseNet.Const;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.HRpc.Descriptors
{
    public class ColumnFamily
    {
        public byte[] Name { get; }
        public int MaxVersions { get; set; } = 3;
        public int TTL { get; set; } = int.MaxValue;
        public int MinVersion { get; set; } = 0;
        public KeepDeletedCells KeepDeletedCells { get; set; }
        public int BlockSize { get; set; } = 65536;
        public bool IsInMemory { get; set; }
        public Compression Compression { get; set; }
        public bool IsBlockCache { get; set; }
        public BloomFilter BloomFilter { get; set; }
        public int ReplicationScope { get; set; }
        public DataBlockEncoding DataBlockEncoding { get; set; } = DataBlockEncoding.FAST_DIFF;

        public ColumnFamily(byte[] name)
        {
            Name = name;
        }

        public ColumnFamily(string name) : this(name.ToUtf8Bytes())
        {
        }


        public ColumnFamilySchema ToPbSchema()
        {
            var schema = new ColumnFamilySchema
            {
                Name = ByteString.CopyFrom(Name)
            };
            AddAttribute(schema, ColumnFamilyOption.Versions, MaxVersions.ToString());
            AddAttribute(schema, ColumnFamilyOption.Ttl, TTL.ToString());
            AddAttribute(schema, ColumnFamilyOption.MinVersions, MinVersion.ToString());
            AddAttribute(schema, ColumnFamilyOption.KeepDeletedCells, WireValue.Of(KeepDeletedCells));
            AddAttribute(schema, ColumnFamilyOption.BlockSize, BlockSize.ToString());
            AddAttribute(schema, ColumnFamilyOption.Compression, WireValue.Of(Compression));
            AddAttribute(schema, ColumnFamilyOption.BlockCache, IsBlockCache.ToString());
            AddAttribute(schema, ColumnFamilyOption.BloomFilter, WireValue.Of(BloomFilter));
            AddAttribute(schema, ColumnFamilyOption.ReplicationScope, ReplicationScope.ToString());
            AddAttribute(schema, ColumnFamilyOption.DataBlockEncoding, WireValue.Of(DataBlockEncoding));
            return schema;
        }

        private static void AddAttribute(ColumnFamilySchema schema, ColumnFamilyOption option, string value)
        {
            schema.Attributes.Add(new BytesBytesPair
            {
                First = ByteString.CopyFromUtf8(WireValue.Of(option)),
                Second = ByteString.CopyFromUtf8(value)
            });
        }
    }
}