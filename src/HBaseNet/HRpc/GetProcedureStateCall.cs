using System;
using Google.Protobuf;
using HBaseNet.Utility;
using Pb;

namespace HBaseNet.HRpc
{
    public class GetProcedureStateCall : BaseCall
    {
        private readonly string _name;
        public override string Name => _name;
        public ulong ProcId { get; }
        public GetProcedureStateCall(ulong procId, string methodName = null)
        {
            ProcId = procId;
            _name = methodName ?? "getProcedureResult";
        }

        public override byte[] Serialize()
        {
            var req = new GetProcedureResultRequest {ProcId = ProcId};
            return req.ToByteArray();
        }

        public override IMessage ParseResponseFrom(byte[] bts)
        {
            return bts.TryParseTo(GetProcedureResultResponse.Parser.ParseFrom);
        }
    }
}