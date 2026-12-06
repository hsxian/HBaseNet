using HBaseNet.HRpc;
using HBaseNet.Version;
using NUnit.Framework;

namespace HBaseNet.Test.Version
{
    public class VersionAdapterTest
    {
        [Test]
        public void DefaultAdapterCarries1XFacts()
        {
            var adapter = new HBase1XAdapter();

            Assert.That(adapter.Profile, Is.EqualTo(HBaseVersion.V1X));
            Assert.That(adapter.MasterZNode, Is.EqualTo("/master"));
            Assert.That(adapter.MetaZNode, Is.EqualTo("/meta-region-server"));
            Assert.That(adapter.MetaTableName, Is.EqualTo("hbase:meta"));
            Assert.That(adapter.ProcedureStateMethod, Is.EqualTo(RpcMethod.GetProcedureResult));
        }

        [Test]
        public void ProcedureCallUsesInjectedMethodName()
        {
            Assert.That(new GetProcedureStateCall(1).Name, Is.EqualTo("getProcedureResult"));
            Assert.That(new GetProcedureStateCall(1, RpcMethod.GetProcedureResult).Name, Is.EqualTo("getProcedureResult"));
            Assert.That(new GetProcedureStateCall(1, "otherProcedure").Name, Is.EqualTo("otherProcedure"));
        }
    }
}
