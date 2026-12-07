using System;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using HBaseNet.Const;
using HBaseNet.HRpc;
using HBaseNet.HRpc.Descriptors;
using HBaseNet.Utility;
using Microsoft.Extensions.DependencyInjection;
using Pb;
using Serilog;
using Regex = System.Text.RegularExpressions.Regex;

namespace HBaseNet.Console
{
    class Program
    {
        static async Task<int> Main(string[] args)
        {
            Log.Logger = new LoggerConfiguration()
                .Enrich.FromLogContext()
                .MinimumLevel.Debug()
                .WriteTo.Console(
                    outputTemplate: "[{Timestamp:yyyy-MM-dd HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}{Exception}")
                .CreateLogger();

            try
            {
                HBaseConfig.Instance.ServiceProvider = new ServiceCollection()
                    .AddLogging(cfg => cfg.AddSerilog(Log.Logger))
                    .BuildServiceProvider();

                var options = RunOptions.Parse(args);
                if (options.Help)
                {
                    RunOptions.PrintUsage();
                    return 0;
                }

                var data = new StudentData();
                Log.Information($"ZooKeeper: {options.ZkQuorum}, table: {options.Table}");

                using var standardBuilder = new StandardClient(options.ZkQuorum) { Timeout = TimeSpan.FromSeconds(60) };
                var client = await standardBuilder.Build();
                if (client is null) throw new InvalidOperationException($"Cannot build StandardClient for {options.ZkQuorum}");

                using var adminBuilder = new AdminClient(options.ZkQuorum) { Timeout = TimeSpan.FromSeconds(60) };
                var admin = await adminBuilder.Build();
                if (admin is null) throw new InvalidOperationException($"Cannot build AdminClient for {options.ZkQuorum}");

                if (options.RunAdminSmoke)
                {
                    await new AdminClientOperation(admin, $"hbasenet_admin_{DateTime.Now:yyyyMMddHHmmss}").ExecAll();
                }

                await EnsureTableAsync(admin, options.Table);

                var single = new SingleThreadOperation(client, options.Table, data, options.ScanBatchSize);
                await single.ExecCheckAndPut();
                await single.ExecAppend();
                await single.ExecIncrement();
                await single.ExecTypedRoundTrip();
                await single.ExecFilter();

                if (!options.SkipLoad)
                {
                    var sth = Stopwatch.StartNew();
                    await new MultiThreadOperation(client, options.Table, data).ExecPut(options.MultiPutCount);
                    Log.Information($"exec multi thread put, count: {options.MultiPutCount}, take: {sth.Elapsed}");

                    sth.Restart();
                    await single.ExecPut(options.SinglePutCount);
                    Log.Information($"exec single thread put, count: {options.SinglePutCount}, take: {sth.Elapsed}");

                    sth.Restart();
                    await single.ExecScan();
                    Log.Information($"exec scan, take: {sth.Elapsed}");

                    sth.Restart();
                    await single.ExecScanAndDelete();
                    Log.Information($"exec scan and delete, take: {sth.Elapsed}");
                }
                else
                {
                    Log.Information("load phase skipped");
                }

                if (options.DropTable)
                {
                    var tableBytes = options.Table.ToUtf8Bytes();
                    await admin.DisableTable(new DisableTableCall(tableBytes));
                    var deleted = await admin.DeleteTable(new DeleteTableCall(tableBytes));
                    Log.Information($"drop table: {options.Table}, result: {deleted}");
                }

                Log.Information("HBaseNet sample completed");
                return 0;
            }
            catch (Exception ex)
            {
                Log.Fatal(ex, "HBaseNet sample failed");
                return 1;
            }
            finally
            {
                Log.CloseAndFlush();
            }
        }

        private static async Task EnsureTableAsync(IAdminClient admin, string table)
        {
            var tables = await admin.ListTableNames(new ListTableNamesCall { Regex = Regex.Escape(table) });
            if (true == tables?.Any(t => t.Qualifier?.ToStringUtf8() == table)) return;

            await admin.CreateTable(new CreateTableCall(table, new[]
            {
                new ColumnFamily(ConstString.DefaultFamily),
                new ColumnFamily("special")
            })
            {
                SplitKeys = Enumerable.Range('1', 9).Concat(Enumerable.Range('a', 6)).Select(t => $"{(char)t}").ToArray()
            });
        }
    }
}
