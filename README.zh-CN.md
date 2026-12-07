# HBaseNet

[![NuGet Badge](https://img.shields.io/nuget/v/HBaseNet.svg)](https://www.nuget.org/packages/HBaseNet)

[English](README.md) · [中文](README.zh-CN.md)

纯 C# 实现的 HBase 客户端。它直接通过 ZooKeeper、HBase Master 和 RegionServer 的 RPC 协议通信，不需要 Java 代理层，也不依赖 REST/Thrift 网关。

库的目标框架是 `netstandard2.1`；测试项目和示例项目使用 `net10.0`。

## 功能

- 直接 RPC 调用：`Get`、`Put`、`Delete`、`Append`、`Increment`、`CheckAndPut`、`Scan`、`Multi`、`BulkLoadHFile`
- 管理操作：创建/列出/启用/禁用/删除表，获取集群状态
- 异步 socket 收发与取消；KeyValue CellBlock 响应解码
- 通过 `hbase:meta` 定位 region，并带进程内 region 缓存
- Filter/Comparator 映射到 HBase Java 类名
- 基于特性与转换器的 POCO ↔ 列值转换
- 复用同一映射缓存的强类型 `Get<T>` / `Put<T>` / `Scan<T>` 扩展
- RPC、版本、认证、描述符和正则配置改用枚举，wire 字符串仍显式固定
- 可替换接缝：`IRpcTransport`、`IConnectionHeaderAdapter`、`IVersionAdapter`
- 公共客户端方法支持 `CancellationToken`

## 支持与实测版本

声明支持：HBase >= 1.0。

2026-12-06 使用 Docker 实测：

| HBase | 镜像 | 强类型集成测试 |
| --- | --- | --- |
| 1.4 | `harisekhon/hbase:1.4` | 通过 |
| 2.1.2 | `dajobe/hbase:latest` | 通过 |
| 2.6.5 | `openeuler/hbase:2.6.5-oe2403sp3` | 早前验证通过 |
| 3.0.0 | `openeuler/hbase:3.0.0-oe2403sp4` | 通过 |

强类型集成测试覆盖：构建 Admin/Standard 客户端、集群状态、建表/删表、强类型 `Put`/`Get`/`Scan`、枚举属性、`Multi` 和删除行。真正的 bulk load 还需要 RegionServer 能访问的 HFile 路径，不在该测试内。

测试环境：standalone HBase + 本地文件系统 + Simple Auth。未覆盖 Kerberos/SASL、CellBlock/codec、Multi/BulkLoad、locality 感知以及跨 region 大批量扫描。

## 安装

```bash
dotnet add package HBaseNet
```

或直接引用项目：

```xml
<ProjectReference Include="path/to/HBaseNet/src/HBaseNet/HBaseNet.csproj" />
```

常用命名空间：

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

## 快速开始

通过 ZooKeeper quorum 构建客户端。定位 master 或 meta region 失败时，`Build()` 返回 `null`。

```csharp
var zkQuorum = "zookeeper-host:2181";

using var admin = await new AdminClient(zkQuorum).Build();
using var client = await new StandardClient(zkQuorum).Build();
if (admin == null || client == null) return;
```

`AdminClient` 和 `StandardClient` 相互独立，按需构建即可。

## 管理操作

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

`CreateTable`、`DeleteTable`、`EnableTable` 和 `DisableTable` 会等待对应的 master procedure。短暂的 `PleaseHoldException` 会在 `Timeout` 时间窗内自动重试。

## 数据操作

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

底层 API 的列值始终是 `byte[]`。字符串用 `ToUtf8Bytes()`，数值类型可用 `EndianBitConverter` 转换。强类型扩展会代为完成这些映射：

```csharp
await client.Put(table.ToUtf8Bytes(), rowKey.ToUtf8Bytes(), new Student
{
    Name = "Anna",
    Age = 20,
    State = StudentState.Active
});

var student = await client.Get<Student>(new GetCall(table, rowKey));
```

`Get<T>` 在行没有任何 cell 时返回 `default`。`Scan<T>` 每个扫描器只构建一次映射缓存：

```csharp
using var scanner = client.Scan<Student>(new ScanCall(table, "", ""));
while (scanner.CanContinueNext)
{
    var students = await scanner.Next();
    if (students?.Any() != true) continue;
}
```

枚举属性按枚举名的 UTF-8 字节写入，已有字符串列仍可读取。

`Multi` 批量执行同一个 region 内的调用；`BulkLoadHFile` 传入 RegionServer 可访问的 HFile 路径。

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

## 扫描与过滤器

`Scan` 返回可释放的 `IScanner`。只要 `CanContinueNext` 为 true 就继续调用 `Next()`。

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

过滤器是普通的 `IFilter` 实现：

```csharp
var comparator = new CompareFilter(CompareType.Equal,
    new HBaseNet.Comparator.RegexStringComparator(
        "^..6", 0, RegexCharset.Utf8, RegexEngine.Joni));

using var scanner = client.Scan(new ScanCall(table, "", "")
{
    Filters = new RowFilter(comparator),
    NumberOfRows = 10
});
```

可用的 Filter/Comparator 类位于 `HBaseNet.Filter` 和 `HBaseNet.Comparator`。

## POCO 转换

先在模型上声明映射：

```csharp
public enum StudentState { Active, Graduated }

public class Student
{
    public string Name { get; set; }
    public int Age { get; set; }
    public StudentState State { get; set; }

    [HBaseConverter(typeof(DateTimeUnix13Converter))]
    public DateTime Create { get; set; }

    [HBaseConverter(typeof(DateTimeOffsetUnix13Converter))]
    public DateTimeOffset Updated { get; set; }

    [HBaseProperty(family: "special")]
    [HBaseConverter(typeof(JsonStringConverter))]
    public List<string> Courses { get; set; }
}
```

`Put<T>`、`Get<T>`、`Scan<T>` 内部会构建 `ConvertCache`。需要复用时也可以显式传入：

```csharp
var cache = new ConvertCache().BuildCache<Student>(EndianBitConverter.BigEndian);
await client.Put(table.ToUtf8Bytes(), rowKey.ToUtf8Bytes(), student, cache);
var loaded = await client.Get<Student>(new GetCall(table, rowKey), cache);
```

自定义流程仍可手动转换：

```csharp
var values = HBaseConvert.Instance.ConvertToDictionary(student, cache);
var students = HBaseConvert.Instance.ConvertToCustom<Student>(results, cache);
```

## 手动示例与压力测试

`Samples/HBaseNet.Console` 是可重复运行的手动 E2E/压测入口。断言失败时会返回非 0 退出码。

```bash
# 对示例容器执行确定性冒烟测试，不执行批量写入
dotnet run --project Samples/HBaseNet.Console/HBaseNet.Console.csproj -- \
  --zk hbase-docker --table hbasenet_sample --skip-load --drop

# 执行完整压测，并删除测试表
dotnet run --project Samples/HBaseNet.Console/HBaseNet.Console.csproj -- \
  --zk hbase-docker --table hbasenet_sample --put 10000 --single-put 100 --drop
```

运行 `--help` 可查看全部选项。确定性 HBase 操作也已沉淀到 `test/HBaseNet.Test/Integration/` 的 `Integration` 测试中。

## 配置与日志

`HBaseConfig.Instance` 是进程级单例，用于获取 `ILoggerFactory`。

```csharp
HBaseConfig.Instance.ServiceProvider = new ServiceCollection()
    .AddLogging(builder => builder.AddConsole())
    .BuildServiceProvider();
```

客户端常用配置：

```csharp
var client = new StandardClient(zkQuorum)
{
    HBaseRoot = "/hbase",       // master/meta znode 的父路径
    EffectiveUser = "root",     // Simple Auth 用户
    Timeout = TimeSpan.FromSeconds(30),
    RetryCount = 5,
    CallQueueSize = 150
};
```

`HBaseRoot` 只替换父路径，不等同于完整的 ZooKeeper chroot 支持。

## 可扩展性

```csharp
var client = new StandardClient(zkQuorum, new HBase1XAdapter());
```

- `IVersionAdapter` 收口版本差异：master/meta znode 名、meta 表名、procedure 方法名。
- `IRpcTransport` 负责原始帧收发，默认实现是 `SocketRpcTransport`。
- `IConnectionHeaderAdapter` 构造连接头，默认实现是 `SimpleConnectionHeaderAdapter`。

`RegionClient` 也支持注入 transport 和连接头 adapter，方便测试。

## 编译与测试

```bash
dotnet build HBaseNet.sln
dotnet test HBaseNet.sln
```

集成测试位于 `Integration` 分类；未设置 `HBaseNet_ZkQuorum` 时会自动忽略。使用 host network 的容器共用 2181 端口，需逐个运行。

```bash
# HBase 3.0.0（host network）
docker start hbase30
HBaseNet_ZkQuorum=127.0.0.1:2181 HBaseNet_Version=3.0.0 \
  dotnet test test/HBaseNet.Test/HBaseNet.Test.csproj \
  --filter 'TestCategory=Integration'

# HBase 2.1.2（bridge network，先读取容器 IP）
docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' hbase-docker
HBaseNet_ZkQuorum=<容器IP>:2181 HBaseNet_Version=2.1.2 \
  dotnet test test/HBaseNet.Test/HBaseNet.Test.csproj \
  --filter 'TestCategory=Integration'

# HBase 1.4（host network）
docker stop hbase30 && docker start hbase14
# 重启后 master 可能需要在 ZooKeeper 就绪后手动拉起：
docker exec hbase14 /hbase/bin/hbase-daemon.sh start master
docker exec hbase14 /hbase/bin/hbase-daemon.sh start regionserver
HBaseNet_ZkQuorum=127.0.0.1:2181 HBaseNet_Version=1.4 \
  dotnet test test/HBaseNet.Test/HBaseNet.Test.csproj \
  --filter 'TestCategory=Integration'

# 恢复原始容器状态
docker stop hbase14 && docker start hbase30
```

## 已知限制

- 仅支持 Simple Auth；不支持 Kerberos、SASL、TLS 或 RPC 加密
- CellBlock 解码仅支持 `KeyValueCodec`；不支持 compressor 协商或写入 tags
- 不支持 locality/rack 感知
- `IStandardClient`/`IAdminClient` 仍暴露 HBase Call 和 protobuf 响应类型；强类型 `Get<T>`/`Put<T>`/`Scan<T>` 是可选扩展，`SendRPCToRegion` 仅保留在具体类上

## 许可证

Apache-2.0，详见 [LICENSE](LICENSE)。
