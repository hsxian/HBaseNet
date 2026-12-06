using System;
using System.Linq;
using BitConverter;
using Google.Protobuf;
using HBaseNet.Metadata.Annotations;
using HBaseNet.Metadata.Conventions;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Metadata
{
    public class DateTimeOffsetUnix13ConverterTest
    {
        [Test]
        public void RoundTripKeepsInstantAndUsesUtcOffset()
        {
            var converter = new DateTimeOffsetUnix13Converter();
            var source = new DateTimeOffset(2026, 12, 6, 12, 0, 0, TimeSpan.FromHours(8));

            var binary = converter.Write(source);
            var restored = (DateTimeOffset)converter.Read(binary, typeof(DateTimeOffset));

            Assert.That(restored.ToUniversalTime(), Is.EqualTo(source.ToUniversalTime()));
            Assert.That(restored.Offset, Is.EqualTo(TimeSpan.Zero));
        }

        [Test]
        public void WorksThroughPocoMapping()
        {
            var cache = new ConvertCache().BuildCache<Model>(EndianBitConverter.BigEndian);
            var source = new Model
            {
                Updated = new DateTimeOffset(2026, 12, 6, 12, 0, 0, TimeSpan.FromHours(8))
            };

            var values = HBaseConvert.Instance.ConvertToDictionary(source, cache);
            var cell = values["info"]["Updated"];
            var result = new Result();
            result.Cell.Add(new Cell
            {
                Family = ByteString.CopyFromUtf8("info"),
                Qualifier = ByteString.CopyFromUtf8("Updated"),
                Value = ByteString.CopyFrom(cell)
            });

            var restored = HBaseConvert.Instance.ConvertToCustom<Model>(new[] { result }, cache).Single();

            Assert.That(restored.Updated.ToUniversalTime(), Is.EqualTo(source.Updated.ToUniversalTime()));
        }

        public class Model
        {
            [HBaseConverter(typeof(DateTimeOffsetUnix13Converter))]
            public DateTimeOffset Updated { get; set; }
        }
    }
}
