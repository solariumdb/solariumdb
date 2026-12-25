namespace Solarium.Engine;

/// <summary>
/// The thread that keeps zeros after the last record of a database's current WAL file
/// (<see cref="WriteAheadLog.Fill"/>), so that a synced append writes over blocks that the file already has.
/// The database creates one when <see cref="DbOptions.WalFillAheadBytes"/> is set, and disposes it at its
/// close.
/// </summary>
/// <remarks>
/// Only synced appends ask for zeros. An append without a flush gains nothing from them, so a database
/// without synced writes does not write its log twice.
/// </remarks>
internal sealed class WalFiller : IDisposable
{
    // One write of zeros. An append that lands on it waits for it, and a file system can hold every other
    // write of the file while one runs, so it is short: a copy of 256 KiB into the page cache.
    private const int WriteSize = 256 * 1024;

    private readonly long _ahead;
    private readonly Action<Exception> _flushFailed;
    private readonly Thread _thread;
    private readonly object _lock = new();
    private WriteAheadLog? _requested;   // under _lock
    private bool _stopping;              // under _lock
    private long _fills;                 // Interlocked, by the thread
    private long _bytes;                 // Interlocked, by the thread
    private long _failedWrites;          // Interlocked, by the thread

    /// <summary>Starts the thread.</summary>
    /// <param name="ahead">The bytes of zeros to have after the last record of a log.</param>
    /// <param name="flushFailed">
    /// Called on the thread, with no lock of this class or of the log held, when a flush of the zeros failed.
    /// The flush covers records too, so the database must accept no more writes.
    /// </param>
    public WalFiller(long ahead, Action<Exception> flushFailed)
    {
        _ahead = ahead;
        _flushFailed = flushFailed;
        _thread = new Thread(Run) { Name = "solarium-wal-fill", IsBackground = true };
        _thread.Start();
    }

    /// <summary>
    /// The fills that wrote zeros so far, the bytes of zeros they wrote, and the fills that ended at a write
    /// that failed, after which the file of that log grew with its appends.
    /// </summary>
    public (long Fills, long Bytes, long FailedWrites) Counts =>
        (Interlocked.Read(ref _fills), Interlocked.Read(ref _bytes), Interlocked.Read(ref _failedWrites));

    /// <summary>
    /// After a synced append to <paramref name="log"/>: wakes the thread when the log wants zeros. It does not
    /// wait for them.
    /// </summary>
    public void Appended(WriteAheadLog log)
    {
        if (!log.WantsFill(_ahead))
            return;

        lock (_lock)
        {
            _requested = log;
            Monitor.Pulse(_lock);
        }
    }

    /// <summary>
    /// Stops the thread and waits for it. The caller has ended the logs, or ends them now on another thread: a
    /// fill in progress runs to its end otherwise.
    /// </summary>
    public void Dispose()
    {
        lock (_lock)
        {
            _stopping = true;
            Monitor.Pulse(_lock);
        }

        _thread.Join();
    }

    private void Run()
    {
        byte[] zeros = new byte[WriteSize];
        while (true)
        {
            WriteAheadLog log;
            lock (_lock)
            {
                while (_requested is null && !_stopping)
                    Monitor.Wait(_lock);

                if (_stopping)
                    return;

                log = _requested!;
                _requested = null;
            }

            try
            {
                (long written, bool failed) = log.Fill(_ahead, zeros);
                if (written > 0)
                    Interlocked.Increment(ref _fills);

                Interlocked.Add(ref _bytes, written);
                if (failed)
                    Interlocked.Increment(ref _failedWrites);
            }
            catch (Exception e)
            {
                _flushFailed(e);
            }
        }
    }
}
