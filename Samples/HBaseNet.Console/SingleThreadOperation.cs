using System;
using System.Linq;
using System.Threading.Tasks;
using BitConverter;
using HBaseNet.Comparator;
using HBaseNet.Console.Models;
using HBaseNet.Const;
using HBaseNet.HRpc;
using HBaseNet.Utility;
using Pb;
using Serilog;

namespace HBaseNet.Console
{
    public class SingleThreadOperation
    {
        private readonly IStandardClient _client;
        private readonly string _table;
        private readonly byte[] _tableBytes;
        private readonly StudentData _data;
        private readonly int _scanBatchSize;

        public SingleThreadOperation(IStandardClient client, string table, StudentData data, int scanBatchSize)
        {
            _client = client;
            _table = table;
            _tableBytes = table.ToUtf8Bytes();
            _data = data;
            _scanBatchSize = scanBatchSize;
        }

        public async Task ExecPut(int count)
        {
            for (var i = 0; i < count; i++)
            {
                await _client.Put(_tableBytes, _data.NewRowKey().ToUtf8Bytes(), _data.Generate());
            }
        }

        public async Task ExecTypedRoundTrip()
        {
            var rowKey = _data.NewRowKey();
            var source = _data.Generate();
            await _client.Put(_tableBytes, rowKey.ToUtf8Bytes(), source);
            var loaded = await _client.Get<Student>(new GetCall(_table, rowKey));
            if (loaded?.Name != source.Name || loaded.Age != source.Age)
            {
                throw new InvalidOperationException($"typed round-trip failed at key: {rowKey}");
            }

            Log.Information($"typed round-trip at key:{rowKey},success");
        }

        public async Task ExecScan()
        {
            var sc = new ScanCall(_table, "", "g") { NumberOfRows = (uint)_scanBatchSize };
            using var scanner = _client.Scan<Student>(sc);
            var count = 0;
            while (scanner.CanContinueNext)
            {
                var rows = await scanner.Next();
                if (true != rows?.Any()) continue;
                count += rows.Count;
            }

            if (count == 0) throw new InvalidOperationException($"scan '{_table}' returned no rows");
            Log.Information($"scan '{_table}' count:{count}");
        }

        public async Task ExecScanAndDelete(int count = 3)
        {
            using var scanner = _client.Scan(new ScanCall(_table, "", "g") { NumberOfRows = (uint)count });
            var scanResults = await scanner.Next();
            if (true != scanResults?.Any()) throw new InvalidOperationException($"scan '{_table}' has no rows to delete");

            var deleted = 0;
            foreach (var result in scanResults)
            {
                var rowKey = result.Cell.Select(t => t.Row.ToStringUtf8()).FirstOrDefault();
                if (rowKey == null) continue;
                var delResult = await _client.Delete(new MutateCall(_table, rowKey, null));
                if (!delResult.Processed) throw new InvalidOperationException($"delete row at key: {rowKey} failed");
                deleted++;
                Log.Information($"delete row at key: {rowKey}, processed:{delResult.Processed}");
            }

            if (deleted == 0) throw new InvalidOperationException($"scan '{_table}' produced no valid row keys to delete");
        }

        public async Task ExecAppend()
        {
            var rowKey = _data.NewRowKey();
            await _client.Put(new MutateCall(_table, rowKey, _data.Values));
            await _client.Append(new MutateCall(_table, rowKey, ConstString.DefaultFamily, "key", " append"));
            await _client.Append(new MutateCall(_table, rowKey, ConstString.DefaultFamily, "key", " append"));

            var response = await _client.Get(new GetCall(_table, rowKey));
            var value = response?.Result?.Cell?.Count == 1 ? response.Result.Cell[0].Value.ToStringUtf8() : null;
            if (value != "value append append")
            {
                throw new InvalidOperationException($"append failed at key:{rowKey}, value: {value}");
            }

            Log.Information($"append at key:{rowKey},success");
        }

        public async Task ExecIncrement()
        {
            var rowKey = _data.NewRowKey();
            var values = new System.Collections.Generic.Dictionary<string, System.Collections.Generic.Dictionary<string, byte[]>>
            {
                {
                    ConstString.DefaultFamily,
                    new System.Collections.Generic.Dictionary<string, byte[]>
                    {
                        { "key", EndianBitConverter.BigEndian.GetBytes(1L) }
                    }
                }
            };

            var first = await _client.Increment(new MutateCall(_table, rowKey, values));
            var second = await _client.Increment(new MutateCall(_table, rowKey, ConstString.DefaultFamily, "key", 5L));
            if (first != 1 || second != 6)
            {
                throw new InvalidOperationException($"increment failed at key:{rowKey}, first:{first}, second:{second}");
            }

            Log.Information($"increment at key:{rowKey},success");
        }

        public async Task ExecCheckAndPut()
        {
            var rowKey = _data.NewRowKey();
            var put = new MutateCall(_table, rowKey, _data.Values);
            var first = await _client.CheckAndPut(put, ConstString.DefaultFamily, "key", null);
            var second = await _client.CheckAndPut(put, ConstString.DefaultFamily, "key", null);
            if (!first || second)
            {
                throw new InvalidOperationException($"check and put failed at key:{rowKey}, first:{first}, second:{second}");
            }

            Log.Information($"check and put key:{rowKey},success");
        }

        public async Task ExecFilter()
        {
            const char ch = '6';
            var rowKey = $"zz{ch}";
            await _client.Put(new MutateCall(_table, rowKey, ConstString.DefaultFamily, "key", "hit"));

            var sc = new ScanCall(_table, "zz", "z{") { NumberOfRows = 10 };
            var reg = new Filter.CompareFilter(CompareType.Equal, new Comparator.RegexStringComparator($"^..{ch}", 0, RegexCharset.Utf8, RegexEngine.Java));
            sc.Filters = new Filter.RowFilter(reg);
            using var scanner = _client.Scan(sc);
            var matched = 0;
            while (scanner.CanContinueNext)
            {
                var filtered = await scanner.Next();
                if (true != filtered?.Any()) continue;

                foreach (var result in filtered)
                {
                    var key = result.Cell.Select(t => t.Row.ToStringUtf8()).FirstOrDefault();
                    if (string.IsNullOrEmpty(key) || key.Length < 3 || key[2] != ch)
                    {
                        throw new InvalidOperationException($"RegexStringComparator RowFilter returned unexpected key: {key}");
                    }
                    matched++;
                }
            }

            if (matched == 0) throw new InvalidOperationException("RegexStringComparator RowFilter returned no rows");
            Log.Information($"RegexStringComparator of RowFilter matched {matched} rows");
        }
    }
}
