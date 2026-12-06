using System.Collections.Generic;
using Google.Protobuf;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.HRpc
{
    public class BulkLoadHFileCall : BaseCall
    {
        public IDictionary<string, string> FamilyPaths { get; }
        public bool AssignSeqNum { get; set; }
        public override string Name => MethodName(RpcMethod.BulkLoadHFile);

        public BulkLoadHFileCall(byte[] table, byte[] key, IDictionary<string, string> familyPaths)
        {
            Table = table;
            Key = key;
            FamilyPaths = familyPaths;
        }

        public BulkLoadHFileCall(string table, string key, IDictionary<string, string> familyPaths)
            : this(table.ToUtf8Bytes(), key.ToUtf8Bytes(), familyPaths)
        {
        }

        public override byte[] Serialize()
        {
            var request = new BulkLoadHFileRequest
            {
                Region = GetRegionSpecifier(),
                AssignSeqNum = AssignSeqNum
            };
            if (FamilyPaths != null)
            {
                foreach (var pair in FamilyPaths)
                {
                    request.FamilyPath.Add(new BulkLoadHFileRequest.Types.FamilyPath
                    {
                        Family = ByteString.CopyFromUtf8(pair.Key),
                        Path = pair.Value
                    });
                }
            }
            return request.ToByteArray();
        }

        public override IMessage ParseResponseFrom(byte[] bts)
        {
            return bts.TryParseTo(BulkLoadHFileResponse.Parser.ParseFrom);
        }
    }
}
