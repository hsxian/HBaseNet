#nullable disable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using HBaseNet.HRpc;
using HBaseNet.HRpc.Descriptors;
using HBaseNet.Metadata.Annotations;
using HBaseNet.Metadata.Conventions;
using HBaseNet.Utility;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Integration
{
    [Category("Integration")]
    public class HBaseIntegrationTest
    {
        [Test]
        public async Task TypedReadWriteRoundTripAgainstDocker()
        {
            var quorum = GetQuorum();
            var table = "hbasenet_it_" + Guid.NewGuid().ToString("N");
            var rowKey = "row1";
            using var adminBuilder = new AdminClient(quorum) { Timeout = TimeSpan.FromSeconds(60) };
            var admin = await adminBuilder.Build();
            Assert.That(admin, Is.Not.Null, $"Cannot build AdminClient for {quorum}");

            using var clientBuilder = new StandardClient(quorum) { Timeout = TimeSpan.FromSeconds(60) };
            var client = await clientBuilder.Build();
            Assert.That(client, Is.Not.Null, $"Cannot build StandardClient for {quorum}");

            var status = await admin.GetClusterStatus();
            Assert.That(status.ClusterStatus, Is.Not.Null);

            await CreateTableAsync(admin, table);
            try
            {
                var source = new Student
                {
                    Name = "Anna",
                    Age = 20,
                    State = StudentState.Active,
                    CreatedAt = new DateTime(2026, 12, 6, 12, 0, 0, DateTimeKind.Utc)
                };

                await client.Put(table.ToUtf8Bytes(), rowKey.ToUtf8Bytes(), source);

                var loaded = await client.Get<Student>(new GetCall(table, rowKey));
                Assert.That(loaded, Is.Not.Null);
                Assert.That(loaded.Name, Is.EqualTo(source.Name));
                Assert.That(loaded.Age, Is.EqualTo(source.Age));
                Assert.That(loaded.State, Is.EqualTo(StudentState.Active));
                Assert.That(loaded.CreatedAt, Is.EqualTo(source.CreatedAt));

                var multi = new MultiCall(table, rowKey, new ICall[]
                {
                    new MutateCall(table, rowKey, "info", "nick", "A")
                    {
                        MutationType = MutationProto.Types.MutationType.Put
                    },
                    new GetCall(table, rowKey)
                });
                var multiResponse = await client.Multi(multi);
                Assert.That(multiResponse.RegionActionResult, Is.Not.Empty);

                using var scanner = client.Scan<Student>(new ScanCall(table, "", ""));
                var students = new List<Student>();
                while (scanner.CanContinueNext)
                {
                    var batch = await scanner.Next();
                    if (true == batch?.Any()) students.AddRange(batch);
                }
                Assert.That(students.Any(t => t.Name == "Anna" && t.State == StudentState.Active), Is.True);

                await client.Delete(new MutateCall(table, rowKey, null));
                var deleted = await client.Get<Student>(new GetCall(table, rowKey));
                Assert.That(deleted, Is.Null);
            }
            finally
            {
                await DeleteTableAsync(admin, table);
            }
        }

        [Test]
        public async Task RawMutationsAgainstDocker()
        {
            var quorum = GetQuorum();
            var table = "hbasenet_it_raw_" + Guid.NewGuid().ToString("N");
            using var adminBuilder = new AdminClient(quorum) { Timeout = TimeSpan.FromSeconds(60) };
            var admin = await adminBuilder.Build();
            Assert.That(admin, Is.Not.Null, $"Cannot build AdminClient for {quorum}");

            using var clientBuilder = new StandardClient(quorum) { Timeout = TimeSpan.FromSeconds(60) };
            var client = await clientBuilder.Build();
            Assert.That(client, Is.Not.Null, $"Cannot build StandardClient for {quorum}");

            await CreateTableAsync(admin, table);
            try
            {
                var appendKey = "append_row";
                await client.Put(new MutateCall(table, appendKey, "info", "key", "value"));
                await client.Append(new MutateCall(table, appendKey, "info", "key", " append"));
                await client.Append(new MutateCall(table, appendKey, "info", "key", " append"));
                var appended = await client.Get(new GetCall(table, appendKey));
                Assert.That(appended?.Result?.Cell?.Count, Is.EqualTo(1));
                Assert.That(appended.Result.Cell[0].Value.ToStringUtf8(), Is.EqualTo("value append append"));

                var incrementKey = "increment_row";
                await client.Put(new MutateCall(table, incrementKey, new Dictionary<string, Dictionary<string, byte[]>>
                {
                    { "info", new Dictionary<string, byte[]> { { "counter", new byte[] { 0, 0, 0, 0, 0, 0, 0, 1 } } } }
                }));
                var firstIncrement = await client.Increment(new MutateCall(table, incrementKey, "info", "counter", 1L));
                var secondIncrement = await client.Increment(new MutateCall(table, incrementKey, "info", "counter", 5L));
                Assert.That(firstIncrement, Is.EqualTo(2));
                Assert.That(secondIncrement, Is.EqualTo(7));

                var checkAndPutKey = "check_and_put_row";
                var firstCheckAndPut = await client.CheckAndPut(
                    new MutateCall(table, checkAndPutKey, "info", "key", "first"), "info", "key", null);
                var secondCheckAndPut = await client.CheckAndPut(
                    new MutateCall(table, checkAndPutKey, "info", "key", "second"), "info", "key", null);
                Assert.That(firstCheckAndPut, Is.True);
                Assert.That(secondCheckAndPut, Is.False);

                await client.Put(new MutateCall(table, "zz6", "info", "key", "hit"));
                var scan = new ScanCall(table, "zz", "z{") { NumberOfRows = 10 };
                scan.Filters = new Filter.RowFilter(new Filter.CompareFilter(
                    CompareType.Equal,
                    new HBaseNet.Comparator.RegexStringComparator("^..6", 0, HBaseNet.Comparator.RegexCharset.Utf8, HBaseNet.Comparator.RegexEngine.Java)));
                using var scanner = client.Scan(scan);
                var filteredKeys = new List<string>();
                while (scanner.CanContinueNext)
                {
                    var filtered = await scanner.Next();
                    if (true != filtered?.Any()) continue;
                    filteredKeys.AddRange(filtered.Select(t => t.Cell[0].Row.ToStringUtf8()));
                }
                Assert.That(filteredKeys, Is.Not.Empty);
                Assert.That(filteredKeys.All(t => t.Length > 2 && t[2] == '6'), Is.True);
            }
            finally
            {
                await DeleteTableAsync(admin, table);
            }
        }

        private static string GetQuorum()
        {
            var quorum = Environment.GetEnvironmentVariable("HBaseNet_ZkQuorum");
            if (string.IsNullOrWhiteSpace(quorum)) Assert.Ignore("Set HBaseNet_ZkQuorum to run integration tests.");
            return quorum;
        }

        private static async Task CreateTableAsync(IAdminClient admin, string table)
        {
            var created = await admin.CreateTable(new CreateTableCall(table, new[]
            {
                new ColumnFamily("info")
                {
                    Compression = Compression.NONE,
                    DataBlockEncoding = DataBlockEncoding.NONE,
                    BloomFilter = BloomFilter.ROW
                }
            }));
            Assert.That(created, Is.True, $"Cannot create table {table}");
        }

        private static async Task DeleteTableAsync(IAdminClient admin, string table)
        {
            await admin.DisableTable(new DisableTableCall(table));
            await admin.DeleteTable(new DeleteTableCall(table));
        }

        public enum StudentState
        {
            Active,
            Graduated
        }

        public class Student
        {
            public string Name { get; set; }
            public int Age { get; set; }
            public StudentState State { get; set; }
            [HBaseConverter(typeof(DateTimeUnix13Converter))]
            public DateTime CreatedAt { get; set; }
        }
    }
}
