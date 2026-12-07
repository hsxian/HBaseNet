using System;
using System.Threading.Tasks;
using HBaseNet.Const;
using HBaseNet.HRpc;
using HBaseNet.HRpc.Descriptors;
using Pb;
using Serilog;

namespace HBaseNet.Console
{
    public class AdminClientOperation
    {
        private readonly IAdminClient _admin;
        private readonly string _table;

        public AdminClientOperation(IAdminClient admin, string table)
        {
            _admin = admin;
            _table = table;
        }

        public async Task ExecAll()
        {
            var status = await _admin.GetClusterStatus();
            foreach (var liveServer in status.ClusterStatus.LiveServers)
            {
                foreach (var regionLoad in liveServer.ServerLoad.RegionLoads)
                {
                    Log.Information($"RegionSpecifier:{regionLoad.RegionSpecifier.Value.ToStringUtf8()}");
                }
            }

            var create = new CreateTableCall(_table, new[]
            {
                new ColumnFamily(ConstByte.DefaultFamily)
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
            })
            {
                SplitKeys = new[] { "0", "5" }
            };

            var created = await _admin.CreateTable(create);
            if (!created) throw new InvalidOperationException($"create admin table {_table} failed");
            Log.Information($"Create table: {_table},result:{created}");

            var disabled = await _admin.DisableTable(new DisableTableCall(_table));
            if (!disabled) throw new InvalidOperationException($"disable admin table {_table} failed");
            Log.Information($"Disable table: {_table},result:{disabled}");

            var deleted = await _admin.DeleteTable(new DeleteTableCall(_table));
            if (!deleted) throw new InvalidOperationException($"delete admin table {_table} failed");
            Log.Information($"Delete table: {_table},result:{deleted}");
        }
    }
}
