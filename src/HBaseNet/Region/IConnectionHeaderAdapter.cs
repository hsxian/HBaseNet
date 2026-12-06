namespace HBaseNet.Region
{
    public interface IConnectionHeaderAdapter
    {
        AuthProfile Profile { get; }
        byte[] Build(RegionType type, string effectiveUser);
    }
}
