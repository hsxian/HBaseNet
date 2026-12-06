using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace HBaseNet.Typed
{
    public interface ITypedScanner<T> : IDisposable
    {
        bool CanContinueNext { get; }
        Task<List<T>> Next();
        Task Close();
    }
}
