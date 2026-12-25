using Solarium.Storage;

namespace Solarium.Tests;

/// <summary>
/// Wraps an environment so a test can hold or fail what fills a WAL file with zeros ahead of its records
/// (<see cref="DbOptions.WalFillAheadBytes"/>), and nothing else: the writes of a <c>.log</c> file that hold only
/// zeros, and the flushes through the handle that made one. No other write of a WAL file is all zeros.
/// </summary>
public sealed class WalFillEnvironment(IStorageEnvironment inner) : IStorageEnvironment
{
    /// <summary>Writes of zeros wait while this is reset.</summary>
    public ManualResetEventSlim ZeroGate { get; } = new(initialState: true);

    /// <summary>Set when a write of zeros starts.</summary>
    public ManualResetEventSlim ZerosStarted { get; } = new();

    /// <summary>Writes of zeros at or past this offset throw, as on a full disk, after they wrote half of their bytes.</summary>
    public long FailZerosFrom { get; set; } = long.MaxValue;

    /// <summary>When true, the flushes of the zeros throw <see cref="IOException"/>.</summary>
    public volatile bool FailZeroFlushes;

    /// <inheritdoc />
    public string Name => $"wal fill over {inner.Name}";

    /// <summary>Opens the gate when disposed, so a test that fails while it holds a write does not hang in the close.</summary>
    public GateRelease OpenGateAtEnd() => new(this);

    /// <inheritdoc />
    public IStorageFile OpenFile(string path)
    {
        IStorageFile file = inner.OpenFile(path);
        return path.EndsWith(".log", StringComparison.Ordinal) ? new LogFile(file, this) : file;
    }

    /// <summary>Opens the <see cref="ZeroGate"/> of an environment when disposed; see <see cref="OpenGateAtEnd"/>.</summary>
    public sealed class GateRelease(WalFillEnvironment environment) : IDisposable
    {
        /// <summary>Sets <see cref="ZeroGate"/>.</summary>
        public void Dispose() => environment.ZeroGate.Set();
    }

    private sealed class LogFile(IStorageFile file, WalFillEnvironment owner) : IStorageFile
    {
        private volatile bool _wroteZeros;

        public long GetLength() => file.GetLength();

        public int Read(Span<byte> buffer, long offset) => file.Read(buffer, offset);

        public void Write(ReadOnlySpan<byte> buffer, long offset)
        {
            if (buffer.ContainsAnyExcept((byte)0))
            {
                file.Write(buffer, offset);
                return;
            }

            _wroteZeros = true;
            owner.ZerosStarted.Set();
            owner.ZeroGate.Wait();
            if (offset >= owner.FailZerosFrom)
            {
                file.Write(buffer[..(buffer.Length / 2)], offset);
                throw new IOException("injected: no space left on device");
            }

            file.Write(buffer, offset);
        }

        public void SyncRange(long offset, long length) => file.SyncRange(offset, length);

        public void Flush()
        {
            if (_wroteZeros && owner.FailZeroFlushes)
                throw new IOException("injected flush failure");

            file.Flush();
        }

        public void SetLength(long length) => file.SetLength(length);

        public void Dispose() => file.Dispose();
    }
}
