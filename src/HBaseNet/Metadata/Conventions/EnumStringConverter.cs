using System;
using HBaseNet.Utility;

namespace HBaseNet.Metadata.Conventions
{
    public class EnumStringConverter : IByteArrayConverter
    {
        public object Read(byte[] binary, Type objectType, params object[] parameters)
        {
            if (binary == null) return null;
            var type = Nullable.GetUnderlyingType(objectType) ?? objectType;
            return Enum.Parse(type, binary.ToUtf8String());
        }

        public byte[] Write(object value, params object[] parameters)
        {
            return value == null ? null : value.ToString().ToUtf8Bytes();
        }
    }
}
