using HBaseNet.Comparator;
using HBaseNet.Const;
using HBaseNet.Filter;
using NUnit.Framework;

namespace HBaseNet.Test.Const
{
    public class JavaNamesTest
    {
        [Test]
        public void NamesMatchJavaClassNames()
        {
            Assert.That(new PrefixFilter(new byte[0]).Name,
                Is.EqualTo("org.apache.hadoop.hbase.filter.PrefixFilter"));
            Assert.That(new BinaryComparator(null).Name,
                Is.EqualTo("org.apache.hadoop.hbase.filter.BinaryComparator"));
        }
    }
}
