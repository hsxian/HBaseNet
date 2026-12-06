using System.Linq;
using Google.Protobuf;
using HBaseNet.Metadata.Conventions;
using HBaseNet.Utility;
using NUnit.Framework;
using Pb;

namespace HBaseNet.Test.Metadata
{
    public class EnumConverterTest
    {
        [Test]
        public void EnumPropertiesRoundTripThroughPocoMapping()
        {
            var cache = new ConvertCache().BuildCache<Model>();
            var source = new Model { State = State.Done, Optional = State.New };

            var values = HBaseConvert.Instance.ConvertToDictionary(source, cache);

            Assert.That(values["info"]["State"], Is.EqualTo("Done".ToUtf8Bytes()));
            Assert.That(values["info"]["Optional"], Is.EqualTo("New".ToUtf8Bytes()));

            var result = new Result();
            result.Cell.Add(NewCell("State", values["info"]["State"]));
            result.Cell.Add(NewCell("Optional", values["info"]["Optional"]));

            var restored = HBaseConvert.Instance.ConvertToCustom<Model>(new[] { result }, cache).Single();

            Assert.That(restored.State, Is.EqualTo(State.Done));
            Assert.That(restored.Optional, Is.EqualTo(State.New));
        }

        private static Cell NewCell(string qualifier, byte[] value)
        {
            return new Cell
            {
                Family = ByteString.CopyFromUtf8("info"),
                Qualifier = ByteString.CopyFromUtf8(qualifier),
                Value = ByteString.CopyFrom(value)
            };
        }

        public enum State
        {
            New,
            Done
        }

        public class Model
        {
            public State State { get; set; }
            public State? Optional { get; set; }
        }
    }
}
