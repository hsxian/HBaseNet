using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using Google.Protobuf;
using HBaseNet.Const;
using Pb;

namespace HBaseNet.Region
{
    public static class CellBlockCodec
    {
        public const string KeyValueCodecClass = ProtocolConstants.JavaCodecClass;

        public static IList<Cell> Decode(byte[] block)
        {
            var cells = new List<Cell>();
            var offset = 0;
            while (offset + 12 <= block.Length)
            {
                var total = BinaryPrimitives.ReadInt32BigEndian(block.AsSpan(offset, 4));
                if (total < 8 || offset + 4 + total > block.Length) break;
                var keyLen = BinaryPrimitives.ReadInt32BigEndian(block.AsSpan(offset + 4, 4));
                var valueLen = BinaryPrimitives.ReadInt32BigEndian(block.AsSpan(offset + 8, 4));
                if (keyLen < 12 || offset + 12 + keyLen + valueLen > block.Length) break;

                var key = block.AsSpan(offset + 12, keyLen);
                var value = block.AsSpan(offset + 12 + keyLen, valueLen);
                var rowLen = BinaryPrimitives.ReadUInt16BigEndian(key.Slice(0, 2));
                var familyLen = key[2 + rowLen];
                var qualifierLen = keyLen - rowLen - familyLen - 12;
                if (qualifierLen < 0 || rowLen + familyLen + 3 > keyLen) break;

                var cell = new Cell
                {
                    Row = ByteString.CopyFrom(key.Slice(2, rowLen)),
                    Family = ByteString.CopyFrom(key.Slice(3 + rowLen, familyLen)),
                    Qualifier = ByteString.CopyFrom(key.Slice(3 + rowLen + familyLen, qualifierLen)),
                    Timestamp = (ulong)BinaryPrimitives.ReadInt64BigEndian(key.Slice(keyLen - 9, 8)),
                    CellType = (CellType)key[keyLen - 1],
                    Value = ByteString.CopyFrom(value)
                };

                var tagLen = total - 8 - keyLen - valueLen;
                if (tagLen > 2)
                {
                    cell.Tags = ByteString.CopyFrom(block.AsSpan(offset + 12 + keyLen + valueLen + 2, tagLen - 2));
                }

                cells.Add(cell);
                offset += 4 + total;
            }
            return cells;
        }

        public static void Apply(IMessage message, byte[] block)
        {
            var cells = Decode(block);
            var index = 0;
            switch (message)
            {
                case GetResponse get:
                    Fill(get.Result, cells, ref index,
                        get.Result?.AssociatedCellCount > 0 ? (int)get.Result.AssociatedCellCount : cells.Count);
                    break;
                case MutateResponse mutate:
                    Fill(mutate.Result, cells, ref index,
                        mutate.Result?.AssociatedCellCount > 0 ? (int)mutate.Result.AssociatedCellCount : cells.Count);
                    break;
                case ScanResponse scan:
                    if (scan.CellsPerResult.Count > 0)
                    {
                        scan.Results.Clear();
                        foreach (var count in scan.CellsPerResult)
                        {
                            var result = new Result();
                            Fill(result, cells, ref index, (int)count);
                            scan.Results.Add(result);
                        }
                    }
                    else
                    {
                        foreach (var result in scan.Results)
                        {
                            Fill(result, cells, ref index, cells.Count - index);
                        }
                        while (index < cells.Count)
                        {
                            var result = new Result();
                            result.Cell.Add(cells[index++]);
                            scan.Results.Add(result);
                        }
                    }
                    break;
            }
        }

        private static void Fill(Result result, IList<Cell> cells, ref int index, int count)
        {
            if (result == null) return;
            for (var i = 0; i < count && index < cells.Count; i++)
            {
                result.Cell.Add(cells[index++]);
            }
        }
    }
}
