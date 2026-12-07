using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.Console
{
    public class MultiThreadOperation
    {
        private readonly IStandardClient _client;
        private readonly byte[] _tableBytes;
        private readonly StudentData _data;

        public MultiThreadOperation(IStandardClient client, string table, StudentData data)
        {
            _client = client;
            _tableBytes = table.ToUtf8Bytes();
            _data = data;
        }

        public async Task ExecPut(int count)
        {
            var tasks = new List<Task<MutateResponse>>(count);
            for (var i = 0; i < count; i++)
            {
                var student = _data.Generate();
                var rowKey = _data.NewRowKey();
                tasks.Add(_client.Put(_tableBytes, rowKey.ToUtf8Bytes(), student, new DateTime(2019, 1, 1, 1, 1, 1)));
            }

            await Task.WhenAll(tasks);
        }
    }
}
