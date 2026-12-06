namespace HBaseNet.Region.Exceptions
{
    public enum JavaException
    {
        Unknown,
        FailedSanityCheck,
        NotServingRegion,
        RegionMoved,
        RegionOpening,
        PleaseHold,
        CallQueueTooBig,
        DoNotRetryIO
    }
}
