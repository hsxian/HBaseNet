using NUnit.Framework;

namespace HBaseNet.Test
{
    public class ClientInterfaceTest
    {
        [Test]
        public void SendRpcEscapeHatchIsConcreteOnly()
        {
            Assert.That(typeof(IStandardClient).GetMethod("SendRPCToRegion"), Is.Null);
            Assert.That(typeof(StandardClient).GetMethod("SendRPCToRegion"), Is.Not.Null);
        }
    }
}
