using System;
using Pb;

namespace HBaseNet.Region.Exceptions
{
    public static class ExceptionRouter
    {
        public static Exception Create(ExceptionResponse response)
        {
            var message = $"HBase java exception: {response.ExceptionClassName}:{response.StackTrace}";
            if (response.Hostname != null)
            {
                message += $" at {response.Hostname}:{response.Port}";
            }

            if (response.DoNotRetry || ExceptionMap.IsMatch<DoNotRetryIOException>(response.ExceptionClassName))
            {
                return new DoNotRetryIOException(message);
            }
            if (ExceptionMap.IsMatch<CallQueueTooBigException>(response.ExceptionClassName))
            {
                return new CallQueueTooBigException();
            }
            if (ExceptionMap.IsMatch<RetryableException>(response.ExceptionClassName))
            {
                return new RetryableException(message);
            }
            return new Exception(message);
        }

        public static bool CanRetry(Exception error)
        {
            return error is RetryableException || error is CallQueueTooBigException;
        }
    }
}
