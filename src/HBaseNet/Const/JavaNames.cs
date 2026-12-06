namespace HBaseNet.Const
{
    public static class JavaNames
    {
        public static string Filter<T>() => ProtocolConstants.JavaFilterPrefix + typeof(T).Name;
        public static string Comparator<T>() => ProtocolConstants.JavaFilterPrefix + typeof(T).Name;
    }
}
