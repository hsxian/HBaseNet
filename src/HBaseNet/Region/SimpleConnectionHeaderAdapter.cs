using BitConverter;
using Google.Protobuf;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.Region
{
    public class SimpleConnectionHeaderAdapter : IConnectionHeaderAdapter
    {
        public string Profile => "simple";
        public string CellBlockCodecClass { get; set; } = CellBlockCodec.KeyValueCodecClass;
        public string CellBlockCompressorClass { get; set; }

        public byte[] Build(RegionType type, string effectiveUser)
        {
            var header = new ConnectionHeader
            {
                UserInfo = new UserInformation { EffectiveUser = effectiveUser },
                ServiceName = type.ToString()
            };
            if (CellBlockCodecClass != null) header.CellBlockCodecClass = CellBlockCodecClass;
            if (CellBlockCompressorClass != null) header.CellBlockCompressorClass = CellBlockCompressorClass;
            var data = header.ToByteArray();
            var magic = "HBas\x00\x50".ToUtf8Bytes(); // \x50 = Simple Auth.
            var buf = new byte[magic.Length + 4 + data.Length];
            magic.CopyTo(buf, 0);
            EndianBitConverter.BigEndian.GetBytes((uint)data.Length).CopyTo(buf, magic.Length);
            data.CopyTo(buf, magic.Length + 4);
            return buf;
        }
    }
}
