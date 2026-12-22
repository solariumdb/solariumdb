using System.Diagnostics;

namespace Solarium.Engine;

/// <summary>
/// The buffers of one database for the WAL records that are too large for a thread to keep. A writer rents one
/// for each such record and returns it when its write is done, so a workload that writes large batches all the
/// time does not allocate an array on the large object heap for each of them. Safe from any thread.
/// </summary>
/// <remarks>
/// The pool holds at most <see cref="MaxKept"/> buffers of at most the length it was created with, and no more
/// than the writers that had a large record at once: a new buffer is made only when every buffer is rented, or in
/// place of one that is too short. A buffer that is never returned costs the pool nothing but a later allocation.
/// </remarks>
internal sealed class RecordBufferPool
{
    /// <summary>The most buffers the pool keeps. The threads that write large batches are few: a log's writers, or one flush.</summary>
    public const int MaxKept = 8;

    // The lengths of new buffers are multiples of this, so records of about the same size share a buffer.
    private const int LengthStep = 64 * 1024;

    private readonly object _lock = new();
    private readonly List<byte[]> _kept = new(MaxKept);   // under _lock: the shortest first
    private readonly int _maxLength;

    /// <summary>A pool that keeps buffers of up to <paramref name="maxLength"/> bytes. A longer record gets an array that is not kept.</summary>
    public RecordBufferPool(int maxLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxLength);
        _maxLength = maxLength;
    }

    /// <summary>
    /// A buffer of at least <paramref name="length"/> bytes, which holds what its last user left in it. It is the
    /// caller's alone until <see cref="Return"/>.
    /// </summary>
    public byte[] Rent(int length)
    {
        if (length > _maxLength)
            return GC.AllocateUninitializedArray<byte>(length);

        lock (_lock)
        {
            int index = FirstOfLength(length);
            if (index < _kept.Count)
            {
                byte[] buffer = _kept[index];
                _kept.RemoveAt(index);
                return buffer;
            }

            // Every kept buffer is too short. The new one takes the place of the shortest, so records that grow
            // do not leave a buffer of each length behind.
            if (_kept.Count > 0)
                _kept.RemoveAt(0);
        }

        long rounded = (length + LengthStep - 1L) / LengthStep * LengthStep;
        return GC.AllocateUninitializedArray<byte>((int)Math.Min(rounded, _maxLength));
    }

    /// <summary>
    /// Takes back a buffer of <see cref="Rent"/>, once. The caller must know that nothing reads it any more, neither
    /// the leader of its write group nor the system: the next <see cref="Rent"/> gives it to another writer.
    /// </summary>
    public void Return(byte[] buffer)
    {
        if (buffer.Length > _maxLength)
            return;

#if DEBUG
        // A leader that still reads the record appends this pattern, which does not decode at the next open.
        buffer.AsSpan().Fill(0xDD);
#endif
        lock (_lock)
        {
            Debug.Assert(!_kept.Contains(buffer), "A record buffer was returned twice.");
            if (_kept.Count < MaxKept)
                _kept.Insert(FirstOfLength(buffer.Length), buffer);
        }
    }

    /// <summary>The buffers that the pool keeps now, the shortest first, for tests.</summary>
    internal byte[][] Kept()
    {
        lock (_lock)
            return [.. _kept];
    }

    // Under the lock: the index of the shortest kept buffer of at least length bytes, or the count when there is none.
    private int FirstOfLength(int length)
    {
        int index = 0;
        while (index < _kept.Count && _kept[index].Length < length)
            index++;

        return index;
    }
}
