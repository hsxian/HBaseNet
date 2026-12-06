using System;
using System.Threading;
using System.Threading.Tasks;
using HBaseNet.HRpc;
using HBaseNet.Metadata.Conventions;
using HBaseNet.Typed;
using Pb;

namespace HBaseNet
{
    public static class StandardClientExtensions
    {
        public static async Task<T> Get<T>(this IStandardClient client, GetCall call,
            ConvertCache cache = null, CancellationToken? token = null) where T : new()
        {
            cache ??= new ConvertCache().BuildCache<T>();
            var response = await client.Get(call, token);
            return response?.Result?.Cell?.Count > 0
                ? HBaseConvert.Instance.ConvertToCustom<T>(response.Result, cache)
                : default;
        }

        public static Task<MutateResponse> Put<T>(this IStandardClient client, byte[] table, byte[] rowKey,
            T value, ConvertCache cache = null, CancellationToken? token = null) where T : class
        {
            return client.Put(ToPutCall(table, rowKey, value, null, cache), token);
        }

        public static Task<MutateResponse> Put<T>(this IStandardClient client, byte[] table, byte[] rowKey,
            T value, DateTime? timestamp, ConvertCache cache = null, CancellationToken? token = null) where T : class
        {
            return client.Put(ToPutCall(table, rowKey, value, timestamp, cache), token);
        }

        public static ITypedScanner<T> Scan<T>(this IStandardClient client, ScanCall call,
            ConvertCache cache = null, CancellationToken? token = null) where T : new()
        {
            cache ??= new ConvertCache().BuildCache<T>();
            return new TypedScanner<T>(client.Scan(call, token), cache);
        }

        private static MutateCall ToPutCall<T>(byte[] table, byte[] rowKey, T value,
            DateTime? timestamp, ConvertCache cache) where T : class
        {
            cache ??= new ConvertCache().BuildCache<T>();
            var values = HBaseConvert.Instance.ConvertToDictionary(value, cache);
            return new MutateCall(table, rowKey, values) { Timestamp = timestamp };
        }
    }
}
