namespace HBaseNet.HRpc
{
    public enum RpcMethod
    {
        Get,
        Mutate,
        Multi,
        Scan,
        BulkLoadHFile,
        CreateTable,
        DeleteTable,
        DisableTable,
        EnableTable,
        GetClusterStatus,
        GetTableNames,
        GetProcedureResult
    }
}
