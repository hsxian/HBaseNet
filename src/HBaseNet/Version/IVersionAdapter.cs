namespace HBaseNet.Version
{
    public interface IVersionAdapter
    {
        string Profile { get; }
        string MasterZNode { get; }
        string MetaZNode { get; }
        string MetaTableName { get; }
        string ProcedureStateMethod { get; }
    }
}
