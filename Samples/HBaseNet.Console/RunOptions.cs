using System;

namespace HBaseNet.Console
{
    public sealed class RunOptions
    {
        public string ZkQuorum { get; private set; } = DefaultZkQuorum();
        public string Table { get; private set; } = "student";
        public int MultiPutCount { get; private set; } = 1000;
        public int SinglePutCount { get; private set; } = 100;
        public int ScanBatchSize { get; private set; } = 1000;
        public bool DropTable { get; private set; }
        public bool RunAdminSmoke { get; private set; } = true;
        public bool SkipLoad { get; private set; }
        public bool Help { get; private set; }

        public static RunOptions Parse(string[] args)
        {
            var options = new RunOptions();
            for (var i = 0; i < args.Length; i++)
            {
                switch (args[i])
                {
                    case "--zk":
                        options.ZkQuorum = Next(args, ref i, "--zk");
                        break;
                    case "--table":
                        options.Table = Next(args, ref i, "--table");
                        break;
                    case "--put":
                        options.MultiPutCount = Positive(Next(args, ref i, "--put"), "--put");
                        break;
                    case "--single-put":
                        options.SinglePutCount = Positive(Next(args, ref i, "--single-put"), "--single-put");
                        break;
                    case "--scan-batch":
                        options.ScanBatchSize = Positive(Next(args, ref i, "--scan-batch"), "--scan-batch");
                        break;
                    case "--drop":
                        options.DropTable = true;
                        break;
                    case "--no-admin":
                        options.RunAdminSmoke = false;
                        break;
                    case "--skip-load":
                        options.SkipLoad = true;
                        break;
                    case "--help":
                    case "-h":
                        options.Help = true;
                        break;
                    default:
                        throw new ArgumentException($"unknown option: {args[i]}");
                }
            }

            return options;
        }

        public static void PrintUsage()
        {
            System.Console.WriteLine(@"Usage:
  dotnet run --project Samples/HBaseNet.Console/HBaseNet.Console.csproj -- [options]

Options:
  --zk <quorum>          ZooKeeper quorum. Env: HBaseNet_ZkQuorum, default: hbase-docker
  --table <name>         Table for data operations, default: student
  --put <count>          Multi-threaded put count, default: 1000
  --single-put <count>   Single-threaded put count, default: 100
  --scan-batch <count>   Scanner max rows per RPC, default: 1000
  --skip-load            Run only deterministic smoke checks
  --no-admin             Skip the admin create/disable/delete smoke table
  --drop                 Drop --table after the run
  --help                 Show this help");
        }

        private static string DefaultZkQuorum()
        {
            var value = Environment.GetEnvironmentVariable("HBaseNet_ZkQuorum");
            return string.IsNullOrWhiteSpace(value) ? "hbase-docker" : value;
        }

        private static string Next(string[] args, ref int index, string option)
        {
            if (index + 1 >= args.Length) throw new ArgumentException($"missing value for {option}");
            index++;
            return args[index];
        }

        private static int Positive(string value, string option)
        {
            return int.TryParse(value, out var count) && count > 0
                ? count
                : throw new ArgumentException($"{option} must be a positive integer");
        }
    }
}
