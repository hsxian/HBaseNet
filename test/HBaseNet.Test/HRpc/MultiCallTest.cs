#nullable disable
using System.Collections.Generic;
using System.Linq;
using Google.Protobuf;
using HBaseNet.HRpc;
using HBaseNet.Utility;
using NUnit.Framework;
using Pb;
using RegionInfo = HBaseNet.Region.RegionInfo;

namespace HBaseNet.Test.HRpc
{
    public class MultiCallTest
    {
        private static RegionInfo Region => new RegionInfo(0, null, null, "student,,1".ToUtf8Bytes(), null);

        [Test]
        public void MultiSerializesActionsWithIndexes()
        {
            var put = new MutateCall("student", "row1", "info", "name", "Anna")
            {
                MutationType = MutationProto.Types.MutationType.Put,
                Info = Region
            };
            var get = new GetCall("student", "row1") { Info = Region };
            var call = new MultiCall("student", "row1", new ICall[] { put, get })
            {
                Info = Region
            };

            var request = MultiRequest.Parser.ParseFrom(call.Serialize());

            Assert.That(call.Name, Is.EqualTo("Multi"));
            Assert.That(request.RegionAction.Count, Is.EqualTo(1));
            Assert.That(request.RegionAction[0].Action.Count, Is.EqualTo(2));
            Assert.That(request.RegionAction[0].Action.Select(a => a.Index), Is.EqualTo(new uint[] { 0, 1 }));
            Assert.That(request.RegionAction[0].Action[0].Mutation.Row.ToStringUtf8(), Is.EqualTo("row1"));
            Assert.That(request.RegionAction[0].Action[1].Get.Row.ToStringUtf8(), Is.EqualTo("row1"));
        }

        [Test]
        public void BulkLoadSerializesFamilyPaths()
        {
            var call = new BulkLoadHFileCall("student", "row1", new Dictionary<string, string>
            {
                ["info"] = "/tmp/hfile/info"
            })
            {
                Info = Region,
                AssignSeqNum = true
            };

            var request = BulkLoadHFileRequest.Parser.ParseFrom(call.Serialize());

            Assert.That(call.Name, Is.EqualTo("BulkLoadHFile"));
            Assert.That(request.AssignSeqNum, Is.True);
            Assert.That(request.FamilyPath.Count, Is.EqualTo(1));
            Assert.That(request.FamilyPath[0].Family.ToStringUtf8(), Is.EqualTo("info"));
            Assert.That(request.FamilyPath[0].Path, Is.EqualTo("/tmp/hfile/info"));
        }
    }
}
