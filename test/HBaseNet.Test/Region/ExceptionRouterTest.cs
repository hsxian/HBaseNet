using HBaseNet.Region.Exceptions;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Region
{
    public class ExceptionRouterTest
    {
        [Test]
        public void PleaseHoldIsRetryable()
        {
            var error = ExceptionRouter.Create(new ExceptionResponse
            {
                ExceptionClassName = "org.apache.hadoop.hbase.PleaseHoldException"
            });

            Assert.That(error, Is.TypeOf<RetryableException>());
            Assert.That(ExceptionRouter.CanRetry(error), Is.True);
        }

        [Test]
        public void DoNotRetryFlagWins()
        {
            var error = ExceptionRouter.Create(new ExceptionResponse
            {
                ExceptionClassName = "org.apache.hadoop.hbase.PleaseHoldException",
                DoNotRetry = true,
                Hostname = "rs1",
                Port = 16020
            });

            Assert.That(error, Is.TypeOf<DoNotRetryIOException>());
            Assert.That(ExceptionRouter.CanRetry(error), Is.False);
            Assert.That(error.Message, Does.Contain("rs1:16020"));
        }
    }
}
