using System;
using System.Collections.Generic;
using System.Linq;
using HBaseNet.Const;

namespace HBaseNet.Region.Exceptions
{
    public class ExceptionMap
    {
        public static bool IsMatch<T>(string javaCallName) where T : Exception
        {
            return IsMatch<T>(Parse(javaCallName));
        }

        public static bool IsMatch<T>(JavaException exception) where T : Exception
        {
            return JavaExceptionMap.TryGetValue(exception, out var type) && type == typeof(T);
        }

        public static JavaException Parse(string javaCallName)
        {
            return Enum.GetValues(typeof(JavaException))
                .Cast<JavaException>()
                .FirstOrDefault(t => WireValue.Of(t) == javaCallName);
        }

        public static Dictionary<JavaException, Type> JavaExceptionMap { get; } = new Dictionary<JavaException, Type>
        {
            {JavaException.FailedSanityCheck, typeof(RetryableException)},
            {JavaException.NotServingRegion, typeof(RetryableException)},
            {JavaException.RegionMoved, typeof(RetryableException)},
            {JavaException.RegionOpening, typeof(RetryableException)},
            {JavaException.PleaseHold, typeof(RetryableException)},
            {JavaException.CallQueueTooBig, typeof(CallQueueTooBigException)},
            {JavaException.DoNotRetryIO, typeof(DoNotRetryIOException)},
            {JavaException.Unknown, typeof(Exception)},
        };
    }
}
