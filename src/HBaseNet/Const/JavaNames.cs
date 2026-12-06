namespace HBaseNet.Const
{
    public static class JavaNames
    {
        public static string Filter<T>() => ConstString.FilterPath + typeof(T).Name;
        public static string Comparator<T>() => ConstString.ComparatorPath + typeof(T).Name;
    }
}
