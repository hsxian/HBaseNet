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
            var quorum = Environment.GetEnvironmentVariable("HBaseNet_ZkQuorum");
            if (string.IsNullOrWhiteSpace(quorum)) Assert.Ignore("Set HBaseNet_ZkQuorum to run integration tests.");

            var version = Environment.GetEnvironmentVariable("HBaseNet_Version") ?? "unknown";
            var table = "hbasenet_it_" + Guid.NewGuid().ToString("N");
            var rowKey = "row1";
            using var adminBuilder = new AdminClient(quorum) { Timeout = TimeSpan.FromSeconds(60) };
            var admin = await adminBuilder.Build();
            Assert.That(admin, Is.Not.Null, $"Cannot build AdminClient for {version} at {quorum}");

            using var clientBuilder = new StandardClient(quorum) { Timeout = TimeSpan.FromSeconds(60) };
            var client = await clientBuilder.Build();
            Assert.That(client, Is.Not.Null, $"Cannot build StandardClient for {version} at {quorum}");

            var status = await admin.GetClusterStatus();
            Assert.That(status.ClusterStatus, Is.Not.Null);

            var created = await admin.CreateTable(new CreateTableCall(table, new[]
            {
                new ColumnFamily("info")
                {
                    Compression = Compression.NONE,
                    DataBlockEncoding = DataBlockEncoding.NONE,
                    BloomFilter = BloomFilter.ROW
                }
            }));
            Assert.That(created, Is.True, $"Cannot create table {table} on {version}");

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
                await admin.DisableTable(new DisableTableCall(table));
                await admin.DeleteTable(new DeleteTableCall(table));
            }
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
