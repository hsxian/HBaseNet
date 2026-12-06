using System;
using BitConverter;
using HBaseNet.Utility;

namespace HBaseNet.Metadata.Conventions
{
    public class DateTimeOffsetUnix13Converter : IByteArrayConverter
    {
        public object Read(byte[] binary, Type objectType, params object[] parameters)
        {
            if (binary == null) return null;
            var utc = EndianBitConverter.BigEndian.ToUInt64(binary, 0).FromUnixU13();
            return new DateTimeOffset(utc);
        }

        public byte[] Write(object value, params object[] parameters)
        {
            if (value is DateTimeOffset offset)
            {
                return EndianBitConverter.BigEndian.GetBytes(offset.UtcDateTime.ToUnixU13());
            }

            return null;
        }
    }
}
