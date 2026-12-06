using System;
using System.Buffers.Binary;
using System.Text;
using HBaseNet.Region;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Region
{
    public class CellBlockCodecTest
    {
        [Test]
        public void DecodesKeyValueCell()
        {
            var row = Encoding.UTF8.GetBytes("row");
            var family = Encoding.UTF8.GetBytes("info");
            var qualifier = Encoding.UTF8.GetBytes("q");
            var value = Encoding.UTF8.GetBytes("v");
            var key = new byte[2 + row.Length + 1 + family.Length + qualifier.Length + 8 + 1];
            var o = 0;
            BinaryPrimitives.WriteUInt16BigEndian(key.AsSpan(o, 2), (ushort)row.Length); o += 2;
            row.CopyTo(key, o); o += row.Length;
            key[o++] = (byte)family.Length;
            family.CopyTo(key, o); o += family.Length;
            qualifier.CopyTo(key, o); o += qualifier.Length;
            BinaryPrimitives.WriteInt64BigEndian(key.AsSpan(o, 8), 1); o += 8;
            key[o] = (byte)CellType.Put;

            var block = new byte[12 + key.Length + value.Length];
            BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(0, 4), 8 + key.Length + value.Length);
            BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(4, 4), key.Length);
            BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(8, 4), value.Length);
            key.CopyTo(block, 12);
            value.CopyTo(block, 12 + key.Length);

            var cells = CellBlockCodec.Decode(block);

            Assert.That(cells.Count, Is.EqualTo(1));
            Assert.That(cells[0].Row.ToStringUtf8(), Is.EqualTo("row"));
            Assert.That(cells[0].Family.ToStringUtf8(), Is.EqualTo("info"));
            Assert.That(cells[0].Qualifier.ToStringUtf8(), Is.EqualTo("q"));
            Assert.That(cells[0].Value.ToStringUtf8(), Is.EqualTo("v"));
            Assert.That(cells[0].CellType, Is.EqualTo(CellType.Put));
        }
    }
}
