using System.Globalization;
using System.Numerics;
using System.Text;

namespace Solarium;

/// <summary>
/// Counters of a database's reads, as RocksDB's <c>Statistics</c> from <c>CreateDBStatistics</c>: the lookups in the
/// block cache, hits and misses by block kind, and the reads of data blocks from table files, apart from the reads
/// of compactions. <see cref="Ticker"/> lists them. Set it on <see cref="DbOptions.Statistics"/>; a database without
/// it counts nothing. The host creates it; it holds no resource to dispose. One object on several databases sums
/// their counts, as in RocksDB, so give each database its own to read its counts alone, also when the databases
/// share one <see cref="Cache"/>. Safe from any thread.
/// </summary>
/// <remarks>
/// Each counter has one stripe per processor, as RocksDB's statistics have one per core: a read adds to the stripe
/// of the processor it runs on, with an atomic add, so readers on different processors do not write the same cache
/// line. <see cref="GetTickerCount"/> sums the stripes: while reads run it includes part of them, and once they end
/// it includes every one.
/// </remarks>
public sealed class Statistics
{
    // The counters that reads add to. The tickers are these, or sums of them: a partition's index and filter are
    // one cache entry, so one lookup of it is an index lookup and a filter lookup.
    private const int PartitionHits = 0;
    private const int PartitionMisses = 1;
    private const int DataHits = 2;
    private const int DataMisses = 3;
    private const int DataReads = 4;
    private const int DataReadBytes = 5;
    private const int CompactionReadBytes = 6;

    // A stripe takes 128 bytes: room for the counters above, and two cache lines, so the stripes of two processors
    // never share a line, nor a pair of lines that the processor fetches together. The array starts and ends with a
    // stripe that nothing writes, so no stripe shares a line with the array's length, which every add reads, or with
    // the next object in memory.
    private const int StripeLongs = 16;

    private static readonly Ticker[] s_tickers = Enum.GetValues<Ticker>();

    private readonly long[] _counters;
    private readonly int _stripeMask;

    /// <summary>Counters at 0, with a stripe for each processor of the machine, or more: their count is a power of two.</summary>
    public Statistics()
    {
        int stripes = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(1, Environment.ProcessorCount));
        _stripeMask = stripes - 1;
        _counters = new long[(stripes + 2) * StripeLongs];
    }

    /// <summary>The count of <paramref name="ticker"/> since the object was created or <see cref="Reset"/>, as RocksDB's <c>getTickerCount</c>.</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="ticker"/> is not a <see cref="Ticker"/>.</exception>
    public long GetTickerCount(Ticker ticker) => ticker switch
    {
        Ticker.BlockCacheMiss => (2 * Sum(PartitionMisses)) + Sum(DataMisses),
        Ticker.BlockCacheHit => (2 * Sum(PartitionHits)) + Sum(DataHits),
        Ticker.BlockCacheIndexMiss or Ticker.BlockCacheFilterMiss => Sum(PartitionMisses),
        Ticker.BlockCacheIndexHit or Ticker.BlockCacheFilterHit => Sum(PartitionHits),
        Ticker.BlockCacheDataMiss => Sum(DataMisses),
        Ticker.BlockCacheDataHit => Sum(DataHits),
        Ticker.CompactReadBytes => Sum(CompactionReadBytes),
        Ticker.DataBlockReadCount => Sum(DataReads),
        Ticker.DataBlockReadBytes => Sum(DataReadBytes),
        _ => throw new ArgumentOutOfRangeException(nameof(ticker), ticker, "The value is not a ticker."),
    };

    /// <summary>
    /// Sets every counter to 0, as RocksDB's <c>Reset</c>. A read that runs meanwhile counts before the reset or
    /// after it, never in both.
    /// </summary>
    public void Reset()
    {
        for (int i = StripeLongs; i < _counters.Length - StripeLongs; i++)
            Interlocked.Exchange(ref _counters[i], 0);
    }

    /// <summary>
    /// The name of <paramref name="ticker"/>, as RocksDB's <c>TickersNameMap</c> has it, such as
    /// <c>rocksdb.block.cache.hit</c>; a ticker that RocksDB does not have takes the prefix <c>solarium.</c>.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="ticker"/> is not a <see cref="Ticker"/>.</exception>
    public static string TickerName(Ticker ticker) => ticker switch
    {
        Ticker.BlockCacheMiss => "rocksdb.block.cache.miss",
        Ticker.BlockCacheHit => "rocksdb.block.cache.hit",
        Ticker.BlockCacheIndexMiss => "rocksdb.block.cache.index.miss",
        Ticker.BlockCacheIndexHit => "rocksdb.block.cache.index.hit",
        Ticker.BlockCacheFilterMiss => "rocksdb.block.cache.filter.miss",
        Ticker.BlockCacheFilterHit => "rocksdb.block.cache.filter.hit",
        Ticker.BlockCacheDataMiss => "rocksdb.block.cache.data.miss",
        Ticker.BlockCacheDataHit => "rocksdb.block.cache.data.hit",
        Ticker.CompactReadBytes => "rocksdb.compact.read.bytes",
        Ticker.DataBlockReadCount => "solarium.data.block.read.count",
        Ticker.DataBlockReadBytes => "solarium.data.block.read.bytes",
        _ => throw new ArgumentOutOfRangeException(nameof(ticker), ticker, "The value is not a ticker."),
    };

    /// <summary>Every ticker on a line of its own, as RocksDB's <c>ToString</c> writes it: <c>rocksdb.block.cache.miss COUNT : 12</c>.</summary>
    public override string ToString()
    {
        StringBuilder text = new();
        foreach (Ticker ticker in s_tickers)
            text.Append(TickerName(ticker)).Append(" COUNT : ").Append(GetTickerCount(ticker).ToString(CultureInfo.InvariantCulture)).Append('\n');

        return text.ToString();
    }

    /// <summary>Counts one lookup of an index and filter partition in the block cache.</summary>
    internal void RecordPartitionLookup(bool hit) => Add(hit ? PartitionHits : PartitionMisses, 1);

    /// <summary>Counts one lookup of a data block in the block cache.</summary>
    internal void RecordDataBlockLookup(bool hit) => Add(hit ? DataHits : DataMisses, 1);

    /// <summary>Counts one read of a table file for data blocks, outside a compaction, that took <paramref name="bytes"/> bytes.</summary>
    internal void RecordDataBlockRead(long bytes)
    {
        int stripe = Stripe();
        Interlocked.Increment(ref _counters[stripe + DataReads]);
        Interlocked.Add(ref _counters[stripe + DataReadBytes], bytes);
    }

    /// <summary>Counts the <paramref name="bytes"/> of one read that a compaction made of a table it merges.</summary>
    internal void RecordCompactionRead(long bytes) => Add(CompactionReadBytes, bytes);

    private void Add(int counter, long value) => Interlocked.Add(ref _counters[Stripe() + counter], value);

    // The first counter of the stripe of the processor that runs the caller. The processor can change before the
    // add, which then goes to another processor's stripe: the add is atomic, so it only costs a shared line.
    private int Stripe() => ((Thread.GetCurrentProcessorId() & _stripeMask) + 1) * StripeLongs;

    private long Sum(int counter)
    {
        long sum = 0;
        for (int stripe = StripeLongs; stripe < _counters.Length - StripeLongs; stripe += StripeLongs)
            sum += Volatile.Read(ref _counters[stripe + counter]);

        return sum;
    }
}
