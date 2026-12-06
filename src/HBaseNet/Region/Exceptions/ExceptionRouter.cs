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

            var exception = ExceptionMap.Parse(response.ExceptionClassName);
            if (response.DoNotRetry || ExceptionMap.IsMatch<DoNotRetryIOException>(exception))
            {
                return new DoNotRetryIOException(message);
            }
            if (ExceptionMap.IsMatch<CallQueueTooBigException>(exception))
            {
                return new CallQueueTooBigException();
            }
            if (ExceptionMap.IsMatch<RetryableException>(exception))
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
