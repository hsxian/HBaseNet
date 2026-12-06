#nullable disable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using HBaseNet.HRpc;
using HBaseNet.Typed;
using HBaseNet.Utility;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Typed
{
    public class StandardClientExtensionsTest
    {
        [Test]
        public async Task GetDeserializesPoco()
        {
            var client = new FakeClient { GetResult = new GetResponse { Result = NewResult("Anna") } };

            var model = await client.Get<Model>(new GetCall("student", "row1"));

            Assert.That(model.Name, Is.EqualTo("Anna"));
        }

        [Test]
        public async Task GetReturnsDefaultForEmptyResult()
        {
            var client = new FakeClient { GetResult = new GetResponse { Result = new Result() } };

            var model = await client.Get<Model>(new GetCall("student", "missing"));

            Assert.That(model, Is.Null);
        }

        [Test]
        public async Task PutSerializesPoco()
        {
            var client = new FakeClient();

            await client.Put("student".ToUtf8Bytes(), "row1".ToUtf8Bytes(), new Model { Name = "Anna" });

            Assert.That(client.LastPut.Values["info"]["Name"].ToUtf8String(), Is.EqualTo("Anna"));
        }

        [Test]
        public async Task ScanDeserializesPoco()
        {
            var client = new FakeClient();
            client.ScanResults.Add(NewResult("Anna"));

            using var scanner = client.Scan<Model>(new ScanCall("student", "", ""));
            var models = await scanner.Next();

            Assert.That(models.Single().Name, Is.EqualTo("Anna"));
        }

        private static Result NewResult(string name)
        {
            var result = new Result();
            result.Cell.Add(new Cell
            {
                Family = ByteString.CopyFromUtf8("info"),
                Qualifier = ByteString.CopyFromUtf8("Name"),
                Value = ByteString.CopyFromUtf8(name)
            });
            return result;
        }

        public class Model
        {
            public string Name { get; set; }
        }

        private class FakeClient : IStandardClient
        {
            public GetResponse GetResult { get; set; } = new GetResponse();
            public MutateCall LastPut { get; private set; }
            public List<Result> ScanResults { get; } = new List<Result>();

            public IScanner Scan(ScanCall scan, CancellationToken? token = null) => new FakeScanner(ScanResults);
            public Task<GetResponse> Get(GetCall get, CancellationToken? token = null) => Task.FromResult(GetResult);
            public Task<MutateResponse> Put(MutateCall put, CancellationToken? token = null)
            {
                LastPut = put;
                return Task.FromResult(new MutateResponse());
            }

            public Task<MutateResponse> Delete(MutateCall del, CancellationToken? token = null) => throw new NotSupportedException();
            public Task<MultiResponse> Multi(MultiCall multi, CancellationToken? token = null) => throw new NotSupportedException();
            public Task<BulkLoadHFileResponse> BulkLoadHFile(BulkLoadHFileCall call, CancellationToken? token = null) => throw new NotSupportedException();
            public Task<MutateResponse> Append(MutateCall apd, CancellationToken? token = null) => throw new NotSupportedException();
            public Task<long?> Increment(MutateCall inc, CancellationToken? token = null) => throw new NotSupportedException();
            public Task<bool> CheckAndPut(MutateCall put, string family, string qualifier, byte[] expectedValue, CancellationToken? token = null) => throw new NotSupportedException();
            public void Dispose() { }
        }

        private class FakeScanner : IScanner
        {
            private readonly List<Result> _results;
            private bool _done;

            public FakeScanner(List<Result> results) => _results = results;

            public bool CanContinueNext => !_done;
            public Task<List<Result>> Next()
            {
                _done = true;
                return Task.FromResult(_results);
            }

            public Task Close()
            {
                _done = true;
                return Task.CompletedTask;
            }

            public void Dispose() { }
        }
    }
}
