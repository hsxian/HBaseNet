namespace HBaseNet.Region
{
    public interface IConnectionHeaderAdapter
    {
        string Profile { get; }
        byte[] Build(RegionType type, string effectiveUser);
    }
}
