using System;
using HBaseNet.Utility;
using NUnit.Framework;

namespace HBaseNet.Test.Utility
{
    public class DateTimeExTest
    {
        [Test]
        public void UtcRoundTripKeepsInstant()
        {
            var source = new DateTime(2026, 12, 6, 12, 0, 0, DateTimeKind.Utc);

            var restored = source.ToUnixU13().FromUnixU13();

            Assert.That(restored.Kind, Is.EqualTo(DateTimeKind.Utc));
            Assert.That(restored, Is.EqualTo(source));
        }

        [Test]
        public void LocalRoundTripKeepsInstant()
        {
            var source = new DateTime(2026, 12, 6, 12, 0, 0, DateTimeKind.Local);

            var restored = source.ToUnixU13().FromUnixU13().ToLocalTime();

            Assert.That(restored, Is.EqualTo(source));
        }
    }
}
