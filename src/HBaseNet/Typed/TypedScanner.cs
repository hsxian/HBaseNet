using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using HBaseNet.Metadata.Conventions;

namespace HBaseNet.Typed
{
    public class TypedScanner<T> : ITypedScanner<T> where T : new()
    {
        private readonly IScanner _scanner;
        private readonly ConvertCache _cache;

        public TypedScanner(IScanner scanner, ConvertCache cache)
        {
            _scanner = scanner;
            _cache = cache;
        }

        public bool CanContinueNext => _scanner.CanContinueNext;

        public async Task<List<T>> Next()
        {
            var results = await _scanner.Next();
            return results == null ? null : HBaseConvert.Instance.ConvertToCustom<T>(results, _cache).ToList();
        }

        public Task Close() => _scanner.Close();

        public void Dispose() => _scanner.Dispose();
    }
}
