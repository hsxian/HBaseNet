# HBaseNet

[![NuGet Badge](https://buildstats.info/nuget/hbasenet)](https://www.nuget.org/packages/HBaseNet)

[English](README.md) · [中文](README.zh-CN.md)

A pure C# client for HBase. It talks to ZooKeeper, the HBase master and region servers directly through the HBase RPC wire protocol. No Java shim, no REST/Thrift gateway.

The library targets `netstandard2.1`; the test and sample projects target `net10.0`.

## Features

- Direct RPC calls: `Get`, `Put`, `Delete`, `Append`, `Increment`, `CheckAndPut`, `Scan`, `Multi`, `BulkLoadHFile`
- Admin operations: create/list/enable/disable/delete table, cluster status
- Async socket I/O with cancellation; KeyValue CellBlock response decoding
- Region discovery through `hbase:meta`, with an in-process region cache
- Filters and comparators mapped to HBase Java class names
- POCO ↔ column-value conversion with attributes and converters
- Pluggable seams: `IRpcTransport`, `IConnectionHeaderAdapter`, `IVersionAdapter`
- `CancellationToken` on public client methods

## Supported and verified versions

Declared support: HBase >= 1.0.

Verified with Docker on 2026-12-06:

| HBase | Image | Result |
| --- | --- | --- |
| 1.4 | `harisekhon/hbase:1.4` | passed |
| 2.1.2 | `dajobe/hbase:latest` | passed |
| 2.6.5 | `openeuler/hbase:2.6.5-oe2403sp3` | passed |
| 3.0.0 | `openeuler/hbase:3.0.0-oe2403sp4` | passed |

Verified operations: admin build, cluster status, list/create/disable/drop table, put, get, scan, delete, Multi and the BulkLoadHFile RPC path. Bulk loading itself requires an HFile path accessible to the RegionServer.

Test setup: standalone HBase on a local filesystem with Simple Auth. Kerberos/SASL, CellBlock/codec, Multi/BulkLoad, locality awareness and large cross-region scans are not covered.

## Install

```bash
dotnet add package HBaseNet
```

Or reference the project:

```xml
<ProjectReference Include="path/to/HBaseNet/src/HBaseNet/HBaseNet.csproj" />
```

Common namespaces:

```csharp
using HBaseNet;
using HBaseNet.Comparator;
using HBaseNet.Const;
using HBaseNet.Filter;
using HBaseNet.HRpc;
using HBaseNet.HRpc.Descriptors;
using HBaseNet.Metadata.Conventions;
using HBaseNet.Utility;
using Pb;
```

## Quick start

Build a client from the ZooKeeper quorum. `Build()` returns `null` when the master or meta region cannot be located.

```csharp
var zkQuorum = "zookeeper-host:2181";

using var admin = await new AdminClient(zkQuorum).Build();
using var client = await new StandardClient(zkQuorum).Build();
if (admin == null || client == null) return;
```

`AdminClient` and `StandardClient` are independent; build only the one you need.

## Admin operations

```csharp
var table = "student";
var columns = new[]
{
    new ColumnFamily("info")
    {
        Compression = Compression.GZ,
        KeepDeletedCells = KeepDeletedCells.TRUE
    },
    new ColumnFamily("special")
    {
        Compression = Compression.GZ,
        KeepDeletedCells = KeepDeletedCells.TTL,
        DataBlockEncoding = DataBlockEncoding.PREFIX
    }
};

await admin.CreateTable(new CreateTableCall(table, columns)
{
    SplitKeys = new[] { "0", "5" }
});

var tables = await admin.ListTableNames(new ListTableNamesCall { Regex = table });
var status = await admin.GetClusterStatus();

await admin.DisableTable(new DisableTableCall(table));
await admin.DeleteTable(new DeleteTableCall(table));
```

`CreateTable`, `DeleteTable`, `EnableTable` and `DisableTable` wait for the corresponding master procedure. Transient `PleaseHoldException` responses are retried until `Timeout`.

## Data operations

```csharp
var rowKey = "123";
var values = new Dictionary<string, IDictionary<string, byte[]>>
{
    ["info"] = new Dictionary<string, byte[]>
    {
        ["name"] = "Anna".ToUtf8Bytes()
    }
};

await client.Put(new MutateCall(table, rowKey, values));

var get = await client.Get(new GetCall(table, rowKey));
var value = get?.Result?.Cell.FirstOrDefault()?.Value.ToStringUtf8();

await client.Append(new MutateCall(table, rowKey, "info", "name", " Lee"));
var newCount = await client.Increment(new MutateCall(table, rowKey, "info", "count", 1L));

var ok = await client.CheckAndPut(
    new MutateCall(table, rowKey, values), "info", "name", "Anna".ToUtf8Bytes());

await client.Delete(new MutateCall(table, rowKey, null));
```

Values are always `byte[]`. Use `ToUtf8Bytes()` and `EndianBitConverter` for primitives.

`Multi` batches calls inside a single region; `BulkLoadHFile` passes server-visible HFile paths.

```csharp
var batch = new MultiCall(table, rowKey, new ICall[]
{
    new MutateCall(table, rowKey, "info", "k1", "v1")
    {
        MutationType = MutationProto.Types.MutationType.Put
    },
    new GetCall(table, rowKey)
});
var result = await client.Multi(batch);

await client.BulkLoadHFile(new BulkLoadHFileCall(table, rowKey, new Dictionary<string, string>
{
    ["info"] = "/path/visible/to/regionserver/hfile"
}));
```

## Scan and filters

`Scan` returns a disposable `IScanner`. Keep calling `Next()` while `CanContinueNext` is true.

```csharp
using var scanner = client.Scan(new ScanCall(table, "1", "9")
{
    NumberOfRows = 128
});

while (scanner.CanContinueNext)
{
    var batch = await scanner.Next();
    if (batch?.Any() != true) continue;
    foreach (var result in batch)
    {
        Console.WriteLine(result.Cell[0].Row.ToStringUtf8());
    }
}
```

Filters are regular `IFilter` implementations:

```csharp
var comparator = new CompareFilter(CompareType.Equal,
    new RegexStringComparator("^..6", 0, "UTF-8", "JONI"));

using var scanner = client.Scan(new ScanCall(table, "", "")
{
    Filters = new RowFilter(comparator),
    NumberOfRows = 10
});
```

Available filter/comparator classes live in `HBaseNet.Filter` and `HBaseNet.Comparator`.

## POCO conversion

```csharp
public class Student
{
    public string Name { get; set; }
    public int Age { get; set; }

    [HBaseConverter(typeof(DateTimeUnix13Converter))]
    public DateTime Create { get; set; }

    [HBaseConverter(typeof(DateTimeOffsetUnix13Converter))]
    public DateTimeOffset Updated { get; set; }

    [HBaseProperty(family: "special")]
    [HBaseConverter(typeof(JsonStringConverter))]
    public List<string> Courses { get; set; }
}

var cache = new ConvertCache().BuildCache<Student>(EndianBitConverter.BigEndian);
var values = HBaseConvert.Instance.ConvertToDictionary(student, cache);
await client.Put(new MutateCall(table, rowKey, values));

using var scanner = client.Scan(new ScanCall(table, "", ""));
while (scanner.CanContinueNext)
{
    var batch = await scanner.Next();
    var students = HBaseConvert.Instance.ConvertToCustom<Student>(batch, cache);
}
```

See [Samples/HBaseNet.Console/Program.cs](Samples/HBaseNet.Console/Program.cs) for a runnable example.

## Configuration and logging

`HBaseConfig.Instance` is a process-wide singleton used to obtain an `ILoggerFactory`.

```csharp
HBaseConfig.Instance.ServiceProvider = new ServiceCollection()
    .AddLogging(builder => builder.AddConsole())
    .BuildServiceProvider();
```

Per-client settings:

```csharp
var client = new StandardClient(zkQuorum)
{
    HBaseRoot = "/hbase",       // ZooKeeper parent path for master/meta znodes
    EffectiveUser = "root",     // Simple Auth effective user
    Timeout = TimeSpan.FromSeconds(30),
    RetryCount = 5,
    CallQueueSize = 150
};
```

`HBaseRoot` replaces the parent path only; it is not a full ZooKeeper chroot implementation.

## Extensibility

```csharp
var client = new StandardClient(zkQuorum, new HBase1XAdapter());
```

- `IVersionAdapter` owns version-specific facts: master/meta znode names, meta table name, procedure method name.
- `IRpcTransport` owns raw frame send/receive; `SocketRpcTransport` is the default.
- `IConnectionHeaderAdapter` builds the connection header; `SimpleConnectionHeaderAdapter` is the default.

`RegionClient` also accepts a transport and a header adapter for tests.

## Build and test

```bash
dotnet build HBaseNet.sln
dotnet test test/HBaseNet.Test/HBaseNet.Test.csproj
```

## Known limitations

- Simple Auth only; no Kerberos, SASL, TLS or RPC encryption
- CellBlock decoding supports `KeyValueCodec`; no compressor negotiation or tag writing
- No locality/rack awareness
- `IStandardClient`/`IAdminClient` still expose HBase call and protobuf response types; `SendRPCToRegion` is concrete-only

## License

Apache-2.0. See [LICENSE](LICENSE).
