using System;
using System.Collections.Generic;
using System.Linq;
using Bogus;
using Bogus.Extensions;
using HBaseNet.Console.Models;
using HBaseNet.Const;
using HBaseNet.Utility;

namespace HBaseNet.Console
{
    public sealed class StudentData
    {
        private readonly Faker<Student> faker;

        public StudentData()
        {
            Randomizer.Seed = new Random(12345);
            Values = new Dictionary<string, Dictionary<string, byte[]>>
            {
                {
                    ConstString.DefaultFamily,
                    new Dictionary<string, byte[]> { { "key", "value".ToUtf8Bytes() } }
                }
            };
            faker = new Faker<Student>()
                .StrictMode(true)
                .RuleFor(t => t.Name, f => f.Name.FindName())
                .RuleFor(t => t.Address, f => f.Address.FullAddress())
                .RuleFor(t => t.Age, f => f.Random.Int(1, 100))
                .RuleFor(t => t.Create, f => f.Date.Recent())
                .RuleFor(t => t.Modify, f => f.Date.Soon().OrNull(f))
                .RuleFor(t => t.Score, f => f.Random.Float(0, 5))
                .RuleFor(t => t.IsMarried, f => f.Random.Bool().OrNull(f))
                .RuleFor(t => t.Courses, f => Enumerable.Range(0, f.Random.Int(0, 10)).Select(i => f.Company.CompanyName()).ToList().OrNull(f));
        }

        public Dictionary<string, Dictionary<string, byte[]>> Values { get; }

        public string NewRowKey() => Guid.NewGuid().ToString();

        public Student Generate() => faker.Generate();
    }
}
