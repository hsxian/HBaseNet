using Google.Protobuf;
using HBaseNet.Const;

namespace HBaseNet.Comparator
{
    public class RegexStringComparator : IComparator
    {
        public string Name { get; }
        public string Pattern { get; }
        /// <summary>
        /// java.util.regex.Pattern flags
        /// </summary>
        public int PatternFlags { get; }
        public string Charset { get; }
        /// <summary>
        /// Engine implementation type (default=JAVA)
        /// JAVA or JONI
        /// </summary>
        public string Engine { get; }
        public Pb.ByteArrayComparable Comparable { get; }

        public RegexStringComparator(
            string pattern,
            int patternFlags,
            RegexCharset charset = RegexCharset.Utf8,
            RegexEngine engine = RegexEngine.Java
        )
        {
            Pattern = pattern;
            PatternFlags = patternFlags;
            Charset = WireValue.Of(charset);
            Engine = WireValue.Of(engine);
            Name = JavaNames.Comparator<RegexStringComparator>();
        }

        public Pb.Comparator ConvertToPBComparator()
        {
            var internalComparator = new Pb.RegexStringComparator
            {
                Pattern = Pattern,
                PatternFlags = PatternFlags,
                Charset = Charset,
                Engine = Engine
            };
            var comparator = new Pb.Comparator
            {
                Name = Name,
                SerializedComparator = internalComparator.ToByteString()
            };
            return comparator;
        }
    }
}
