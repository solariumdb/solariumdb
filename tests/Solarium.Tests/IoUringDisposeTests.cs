using ioxide;
using Solarium.IoUring;
using Solarium.Storage;
using static Solarium.Tests.Text;

namespace Solarium.Tests;

/// <summary>
/// What the io_uring environment does with a file that is disposed while a call still uses its descriptor, as a
/// database's close disposes its tables under reads in flight: the call ends on the file it started on, and the
/// descriptor closes after it. A wrapper of the reactor holds a read or a write before the ring sees it, so the
/// dispose comes before the kernel takes the descriptor. On Linux the next file opened takes the lowest free
/// descriptor, so a descriptor closed too early sends the held call to that file.
/// </summary>
public sealed class IoUringDisposeTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    [Fact]
    public void A_batch_read_whose_file_is_disposed_in_flight_reads_that_file_and_then_closes_it()
    {
        // macOS and Windows have no io_uring.
        if (!IoUringStorageEnvironment.IsSupported())
            return;

        using IoUringStorageEnvironment environment = new();
        using TempDirectory directory = new();
        HoldingRing ring = new(environment.RingHost);
        IoUringStorageFile file = IoUringStorageFile.Open(ring, directory.Combine("file.dat"), environment.NoteCanceled);
        file.Write(Enumerable.Repeat((byte)'f', 4096).ToArray(), 0);
        file.PageCacheFirst = false;

        // The second request disposes the first one's file while its read waits before the ring, opens a file that
        // the system can give the descriptor's number to, and only then lets the read go to the ring.
        IStorageFile? next = null;
        ActionFile trigger = new(() =>
        {
            file.Dispose();
            next = environment.OpenFile(directory.Combine("next.dat"));
            next.Write(Enumerable.Repeat((byte)'n', 4096).ToArray(), 0);
            ring.Release();
        });

        byte[] first = new byte[4096];
        ReadRequest[] requests = [new ReadRequest(file, first, 0), new ReadRequest(trigger, new byte[1], 0)];
        ring.HoldReads();
        IoUringStorageFile.MultiRead(requests);
        using IStorageFile opened = next!;

        Assert.Equal(1, ring.Held);
        Assert.Equal(4096, requests[0].BytesRead);
        Assert.All(first, b => Assert.Equal((byte)'f', b));
        Assert.Throws<ObjectDisposedException>(() => file.Read(first, 0));

        byte[] back = new byte[4096];
        Assert.Equal(4096, opened.Read(back, 0));
        Assert.All(back, b => Assert.Equal((byte)'n', b));
    }

    [Fact]
    public async Task A_write_whose_file_is_disposed_in_flight_lands_in_that_file_and_not_in_the_next_one()
    {
        if (!IoUringStorageEnvironment.IsSupported())
            return;

        using IoUringStorageEnvironment environment = new();
        using TempDirectory directory = new();
        HoldingRing ring = new(environment.RingHost);
        string path = directory.Combine("file.dat");
        IoUringStorageFile file = IoUringStorageFile.Open(ring, path, environment.NoteCanceled);

        ring.HoldWrites();
        Task write = Task.Factory.StartNew(() => file.Write(B("file"), 0), TaskCreationOptions.LongRunning);
        Assert.True(ring.Holding.Wait(Timeout), "the write never reached the ring");

        file.Dispose();
        using (IStorageFile next = environment.OpenFile(directory.Combine("next.dat")))
        {
            next.Write(B("next"), 0);
            ring.Release();
            await write.WaitAsync(Timeout);

            byte[] back = new byte[8];
            Assert.Equal(4, next.Read(back, 0));
            Assert.Equal("next", S(back.AsSpan(0, 4)));
        }

        Assert.Equal("file", S(File.ReadAllBytes(path)));
        Assert.Throws<ObjectDisposedException>(() => file.Write(B("late"), 0));
    }

    /// <summary>Forwards to a reactor, but holds the reads or the writes a test picks until <see cref="Release"/>.</summary>
    private sealed class HoldingRing(IRingHost inner) : IRingHost
    {
        private readonly Lock _lock = new();
        private readonly List<Action> _held = [];
        private bool _holdReads;
        private bool _holdWrites;
        private int _heldCount;

        /// <summary>Set when the first operation is held.</summary>
        public ManualResetEventSlim Holding { get; } = new();

        /// <summary>The operations held since the ring was made.</summary>
        public int Held => Volatile.Read(ref _heldCount);

        /// <summary>Holds every read from now until <see cref="Release"/>.</summary>
        public void HoldReads()
        {
            lock (_lock)
                _holdReads = true;
        }

        /// <summary>Holds every write from now until <see cref="Release"/>.</summary>
        public void HoldWrites()
        {
            lock (_lock)
                _holdWrites = true;
        }

        /// <summary>Stops holding, and passes the held operations to the reactor in the order they came.</summary>
        public void Release()
        {
            Action[] held;
            lock (_lock)
            {
                _holdReads = false;
                _holdWrites = false;
                held = [.. _held];
                _held.Clear();
            }

            foreach (Action submit in held)
                submit();
        }

        public void SubmitRead(int fd, nint buffer, int length, long offset, IRingCompletion completion)
        {
            if (!Hold(write: false, () => inner.SubmitRead(fd, buffer, length, offset, completion)))
                inner.SubmitRead(fd, buffer, length, offset, completion);
        }

        public void SubmitWrite(int fd, nint buffer, int length, long offset, IRingCompletion completion)
        {
            if (!Hold(write: true, () => inner.SubmitWrite(fd, buffer, length, offset, completion)))
                inner.SubmitWrite(fd, buffer, length, offset, completion);
        }

        public void SubmitConnect(int fd, nint sockaddr, int length, IRingCompletion completion) => inner.SubmitConnect(fd, sockaddr, length, completion);

        public void SubmitSend(int fd, nint buffer, int length, IRingCompletion completion) => inner.SubmitSend(fd, buffer, length, completion);

        public void SubmitRecv(int fd, nint buffer, int length, IRingCompletion completion) => inner.SubmitRecv(fd, buffer, length, completion);

        public void SubmitTimeout(long nanoseconds, IRingCompletion completion) => inner.SubmitTimeout(nanoseconds, completion);

        public bool OnReactorThread => inner.OnReactorThread;

        public void ScheduleOnReactor(Action<object?> callback, object? state) => inner.ScheduleOnReactor(callback, state);

        // The flag is read under the lock, so an operation is either held, and Release passes it on, or passed on now.
        private bool Hold(bool write, Action submit)
        {
            lock (_lock)
            {
                if (!(write ? _holdWrites : _holdReads))
                    return false;

                _held.Add(submit);
                Interlocked.Increment(ref _heldCount);
                Holding.Set();
                return true;
            }
        }
    }

    /// <summary>A file whose first read runs an action, and which then reads as empty.</summary>
    private sealed class ActionFile(Action action) : IStorageFile
    {
        private int _ran;

        public long GetLength() => 0;

        public int Read(Span<byte> buffer, long offset)
        {
            if (Interlocked.Exchange(ref _ran, 1) == 0)
                action();

            return 0;
        }

        public void Write(ReadOnlySpan<byte> buffer, long offset) => throw new NotSupportedException();

        public void Flush() => throw new NotSupportedException();

        public void SetLength(long length) => throw new NotSupportedException();

        public void Dispose()
        {
        }
    }
}
