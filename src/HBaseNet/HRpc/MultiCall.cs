using System;
using System.Collections.Generic;
using System.Linq;
using Google.Protobuf;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.HRpc
{
    public class MultiCall : BaseCall
    {
        public IReadOnlyList<ICall> Calls { get; }
        public override string Name => MethodName(RpcMethod.Multi);

        public MultiCall(byte[] table, byte[] key, IEnumerable<ICall> calls)
        {
            Table = table;
            Key = key;
            Calls = calls?.ToArray() ?? Array.Empty<ICall>();
        }

        public MultiCall(string table, string key, IEnumerable<ICall> calls)
            : this(table.ToUtf8Bytes(), key.ToUtf8Bytes(), calls)
        {
        }

        public override byte[] Serialize()
        {
            var regionAction = new RegionAction { Region = GetRegionSpecifier() };
            for (var i = 0; i < Calls.Count; i++)
            {
                var action = new Pb.Action { Index = (uint)i };
                switch (Calls[i])
                {
                    case GetCall get:
                        get.Info = Info;
                        action.Get = GetRequest.Parser.ParseFrom(get.Serialize()).Get;
                        break;
                    case MutateCall mutate:
                        mutate.Info = Info;
                        action.Mutation = mutate.SerializeToProto().Mutation;
                        break;
                    default:
                        throw new NotSupportedException($"Multi does not support {Calls[i].GetType().Name}");
                }
                regionAction.Action.Add(action);
            }

            var request = new MultiRequest();
            request.RegionAction.Add(regionAction);
            return request.ToByteArray();
        }

        public override IMessage ParseResponseFrom(byte[] bts)
        {
            return bts.TryParseTo(MultiResponse.Parser.ParseFrom);
        }
    }
}
