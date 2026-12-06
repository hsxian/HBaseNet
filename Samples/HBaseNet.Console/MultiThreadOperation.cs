using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using HBaseNet.Console.Models;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.Console
{
    public class MultiThreadOperation
    {
        private readonly IStandardClient _client;

        public MultiThreadOperation(IStandardClient client)
        {
            _client = client;
        }

        public async Task ExecPut(int count)
        {
            var tasks = new List<Task<MutateResponse>>();
            for (var i = 0; i < count; i++)
            {
                var student = Program.StudentFaker.Generate();
                var rowKey = Program.GenerateRandomKey();
                var rs = _client.Put(Program.Table.ToUtf8Bytes(), rowKey.ToUtf8Bytes(), student,
                    new DateTime(2019, 1, 1, 1, 1, 1));
                tasks.Add(rs);
            }

            await Task.WhenAll(tasks);
        }
    }
}
