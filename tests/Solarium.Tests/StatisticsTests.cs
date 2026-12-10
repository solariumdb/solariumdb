using Solarium.IoUring;
using static Solarium.Tests.Text;

namespace Solarium.Tests;

/// <summary>
/// <see cref="DbOptions.Statistics"/>: the lookups in the block cache by block kind, on <c>Get</c>, <c>MultiGet</c>
/// and iterators; the reads of data blocks from the table files, which equal the reads a hooked environment sees;
/// counts of one database only when databases share a cache; no lookup and no read of the workload counted for a
/// compaction; and no lookup lost by readers on many threads.
/// </summary>
public sealed class StatisticsTests : IDisposable
{
    private const int Megabyte = 1024 * 1024;
    private const int KeyCount = 2000;

    private readonly TempDirectory _directory = new();
    private long _tableReads;
    private long _tableReadBytes;

    /// <summary>Every available environment, with each read path: <c>Get</c>, <c>MultiGet</c>, and an iterator forward and back.</summary>
    public static TheoryData<string, string> EnvironmentsAndReadPaths()
    {
        TheoryData<string, string> cases = new();
        foreach (string environment in IoUringStorageEnvironment.IsSupported() ? new[] { "default", "io_uring" } : ["default"])
            foreach (string path in new[] { "get", "multiget", "iterator" })
                cases.Add(environment, path);

        return cases;
    }

    [Fact]
    public void Ticker_names_are_RocksDB_s_and_a_reset_sets_every_count_to_zero()
    {
        Assert.Equal("rocksdb.block.cache.miss", Statistics.TickerName(Ticker.BlockCacheMiss));
        Assert.Equal("rocksdb.block.cache.hit", Statistics.TickerName(Ticker.BlockCacheHit));
        Assert.Equal("rocksdb.block.cache.index.miss", Statistics.TickerName(Ticker.BlockCacheIndexMiss));
        Assert.Equal("rocksdb.block.cache.index.hit", Statistics.TickerName(Ticker.BlockCacheIndexHit));
        Assert.Equal("rocksdb.block.cache.filter.miss", Statistics.TickerName(Ticker.BlockCacheFilterMiss));
        Assert.Equal("rocksdb.block.cache.filter.hit", Statistics.TickerName(Ticker.BlockCacheFilterHit));
        Assert.Equal("rocksdb.block.cache.data.miss", Statistics.TickerName(Ticker.BlockCacheDataMiss));
        Assert.Equal("rocksdb.block.cache.data.hit", Statistics.TickerName(Ticker.BlockCacheDataHit));
        Assert.Equal("rocksdb.compact.read.bytes", Statistics.TickerName(Ticker.CompactReadBytes));
        Assert.Equal("solarium.data.block.read.count", Statistics.TickerName(Ticker.DataBlockReadCount));
        Assert.Equal("solarium.data.block.read.bytes", Statistics.TickerName(Ticker.DataBlockReadBytes));
        Assert.Throws<ArgumentOutOfRangeException>(() => Statistics.TickerName((Ticker)99));

        Statistics statistics = new();
        statistics.RecordPartitionLookup(hit: true);
        statistics.RecordPartitionLookup(hit: false);
        statistics.RecordDataBlockLookup(hit: true);
        statistics.RecordDataBlockLookup(hit: false);
        statistics.RecordDataBlockLookup(hit: false);
        statistics.RecordDataBlockRead(4096);
        statistics.RecordCompactionRead(1000);
        Assert.Equal(3, statistics.GetTickerCount(Ticker.BlockCacheHit));
        Assert.Equal(4, statistics.GetTickerCount(Ticker.BlockCacheMiss));
        Assert.Equal(1, statistics.GetTickerCount(Ticker.BlockCacheFilterMiss));
        Assert.Equal(2, statistics.GetTickerCount(Ticker.BlockCacheDataMiss));
        Assert.Equal(4096, statistics.GetTickerCount(Ticker.DataBlockReadBytes));
        Assert.Contains("rocksdb.block.cache.miss COUNT : 4\n", statistics.ToString(), StringComparison.Ordinal);
        Assert.Contains("rocksdb.compact.read.bytes COUNT : 1000\n", statistics.ToString(), StringComparison.Ordinal);

        statistics.Reset();
        foreach (Ticker ticker in Enum.GetValues<Ticker>())
            Assert.Equal(0, statistics.GetTickerCount(ticker));
    }

    [Theory]
    [MemberData(nameof(EnvironmentsAndReadPaths))]
    public void A_second_read_of_the_same_keys_hits_the_cache_for_every_block_kind_it_holds(string environment, string path)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = Counted(scope);
        Statistics statistics = new();
        using SolariumDb db = SolariumDb.Open(_directory.Combine("db"), Options(hooks, new Cache(64 * Megabyte), statistics, cacheDataBlocks: true, indexInCache: true));
        SortedDictionary<string, string> model = WriteOneTable(db);

        // Opening the flushed table put its partitions in the cache with no lookup.
        AssertNoLookups(statistics);

        ReadAll(db, model, path);
        Counts first = Counts.Of(statistics);
        Assert.Equal(0, first.IndexMiss);
        Assert.True(first.IndexHit > 0);
        Assert.True(first.DataMiss > 0);
        Assert.Equal(first.IndexHit, statistics.GetTickerCount(Ticker.BlockCacheFilterHit));
        Assert.Equal(first.IndexMiss, statistics.GetTickerCount(Ticker.BlockCacheFilterMiss));
        Assert.Equal((2 * first.IndexHit) + first.DataHit, statistics.GetTickerCount(Ticker.BlockCacheHit));
        Assert.Equal((2 * first.IndexMiss) + first.DataMiss, statistics.GetTickerCount(Ticker.BlockCacheMiss));
        if (path != "iterator")
        {
            // One table, and every key in it: each key looks up its partition and its data block once.
            Assert.Equal(KeyCount, first.IndexHit + first.IndexMiss);
            Assert.Equal(KeyCount, first.DataHit + first.DataMiss);
        }

        // Each block that missed came from the file, in reads of its own or in a batch.
        Assert.Equal(Interlocked.Read(ref _tableReads), first.DataReads);
        Assert.Equal(Interlocked.Read(ref _tableReadBytes), first.DataReadBytes);

        // The same lookups again, all hits, and nothing read from the files.
        ReadAll(db, model, path);
        Counts second = Counts.Of(statistics) - first;
        Assert.Equal(0, second.IndexMiss);
        Assert.Equal(0, second.DataMiss);
        Assert.Equal(first.IndexHit, second.IndexHit);
        Assert.Equal(first.DataHit + first.DataMiss, second.DataHit);
        Assert.Equal(0, second.DataReads);
        Assert.Equal(first.DataReads, Interlocked.Read(ref _tableReads));
        Assert.Equal(0, statistics.GetTickerCount(Ticker.CompactReadBytes));
    }

    [Theory]
    [MemberData(nameof(EnvironmentsAndReadPaths))]
    public void Without_cached_data_blocks_no_data_lookup_counts_and_the_file_reads_equal_the_table_reads(string environment, string path)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = Counted(scope);
        Statistics statistics = new();
        using SolariumDb db = SolariumDb.Open(_directory.Combine("db"), Options(hooks, new Cache(64 * Megabyte), statistics, cacheDataBlocks: false, indexInCache: true));
        SortedDictionary<string, string> model = WriteOneTable(db);

        for (int pass = 1; pass <= 2; pass++)
        {
            ReadAll(db, model, path);
            Counts counts = Counts.Of(statistics);
            Assert.Equal(0, counts.DataHit);
            Assert.Equal(0, counts.DataMiss);
            Assert.True(counts.IndexHit > 0);
            Assert.Equal(0, counts.IndexMiss);

            // The index and filter stay in the cache, so every read of the table is a read of data blocks.
            Assert.True(counts.DataReads > 0);
            Assert.Equal(Interlocked.Read(ref _tableReads), counts.DataReads);
            Assert.Equal(Interlocked.Read(ref _tableReadBytes), counts.DataReadBytes);
            // A get reads the block of its key; a batch reads each block of a round once, whatever its keys.
            if (path == "get")
                Assert.Equal(pass * KeyCount, counts.DataReads);
        }
    }

    [Theory]
    [MemberData(nameof(EnvironmentsAndReadPaths))]
    public void A_database_without_a_block_cache_counts_its_data_block_reads_and_no_lookup(string environment, string path)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = Counted(scope);
        Statistics statistics = new();
        using SolariumDb db = SolariumDb.Open(_directory.Combine("db"), Options(hooks, cache: null, statistics, cacheDataBlocks: false, indexInCache: false));
        SortedDictionary<string, string> model = WriteOneTable(db);

        ReadAll(db, model, path);
        AssertNoLookups(statistics);
        Assert.True(statistics.GetTickerCount(Ticker.DataBlockReadCount) > 0);
        Assert.Equal(Interlocked.Read(ref _tableReads), statistics.GetTickerCount(Ticker.DataBlockReadCount));
        Assert.Equal(Interlocked.Read(ref _tableReadBytes), statistics.GetTickerCount(Ticker.DataBlockReadBytes));
    }

    [Theory]
    [MemberData(nameof(EnvironmentsAndReadPaths))]
    public void A_cache_smaller_than_a_partition_counts_each_lookup_as_a_miss_and_each_miss_reads_the_file(string environment, string path)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = Counted(scope);
        Statistics statistics = new();

        // A cache of no capacity evicts each entry as it inserts it, the partitions that the table's open
        // prefetched too: a store larger than the cache at its limit.
        using SolariumDb db = SolariumDb.Open(_directory.Combine("db"), Options(hooks, new Cache(0), statistics, cacheDataBlocks: true, indexInCache: true));
        SortedDictionary<string, string> model = WriteOneTable(db);

        ReadAll(db, model, path);
        Counts counts = Counts.Of(statistics);
        Assert.Equal(0, statistics.GetTickerCount(Ticker.BlockCacheHit));
        Assert.True(counts.IndexMiss > 0);
        Assert.True(counts.DataMiss > 0);
        Assert.Equal(counts.IndexMiss, statistics.GetTickerCount(Ticker.BlockCacheFilterMiss));
        if (path != "iterator")
        {
            Assert.Equal(KeyCount, counts.IndexMiss);
            Assert.Equal(KeyCount, counts.DataMiss);
        }

        // Each partition miss reads the partition's index block and filter block; the rest are data block reads.
        Assert.Equal(Interlocked.Read(ref _tableReads), (2 * counts.IndexMiss) + counts.DataReads);
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Two_databases_that_share_a_cache_count_only_their_own_lookups(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = Counted(scope);
        Cache cache = new(64 * Megabyte);
        Statistics oneStatistics = new();
        Statistics twoStatistics = new();
        using SolariumDb one = SolariumDb.Open(_directory.Combine("one"), Options(hooks, cache, oneStatistics, cacheDataBlocks: true, indexInCache: true));
        using SolariumDb two = SolariumDb.Open(_directory.Combine("two"), Options(hooks, cache, twoStatistics, cacheDataBlocks: true, indexInCache: true));
        using SolariumDb uncounted = SolariumDb.Open(_directory.Combine("uncounted"), Options(hooks, cache, statistics: null, cacheDataBlocks: true, indexInCache: true));
        SortedDictionary<string, string> oneModel = WriteOneTable(one);
        SortedDictionary<string, string> twoModel = WriteOneTable(two);
        SortedDictionary<string, string> uncountedModel = WriteOneTable(uncounted);

        ReadAll(one, oneModel, "get");
        Counts oneCounts = Counts.Of(oneStatistics);
        Assert.Equal(KeyCount, oneCounts.DataHit + oneCounts.DataMiss);
        Assert.Equal(KeyCount, oneCounts.IndexHit);
        AssertNoLookups(twoStatistics);
        Assert.Equal(0, twoStatistics.GetTickerCount(Ticker.DataBlockReadCount));

        // The same keys, table numbers and block offsets in the other database: its own lookups, all misses at
        // first, and none of them in the first database's counts.
        ReadAll(two, twoModel, "get");
        Assert.Equal(oneCounts, Counts.Of(oneStatistics));
        Assert.Equal(oneCounts, Counts.Of(twoStatistics));

        ReadAll(uncounted, uncountedModel, "get");
        ReadAll(uncounted, uncountedModel, "iterator");
        Assert.Equal(oneCounts, Counts.Of(oneStatistics));
        Assert.Equal(oneCounts, Counts.Of(twoStatistics));
    }

    /// <summary>Every available environment, with a cache that holds the tables and with a cache of no capacity.</summary>
    public static TheoryData<string, bool> EnvironmentsAndCaches()
    {
        TheoryData<string, bool> cases = new();
        foreach (string environment in IoUringStorageEnvironment.IsSupported() ? new[] { "default", "io_uring" } : ["default"])
        {
            cases.Add(environment, false);
            cases.Add(environment, true);
        }

        return cases;
    }

    [Theory]
    [MemberData(nameof(EnvironmentsAndCaches))]
    public void A_compaction_counts_its_reads_apart_and_none_of_its_cache_lookups(string environment, bool cacheOfNoCapacity)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HashSet<string> inputs = new(StringComparer.Ordinal);
        bool compacting = false;
        long inputBytes = 0;
        HookedEnvironment hooks = new(scope.Environment)
        {
            ReadDone = (path, _, bytes) =>
            {
                if (Volatile.Read(ref compacting) && inputs.Contains(Path.GetFileName(path)))
                    Interlocked.Add(ref inputBytes, bytes);
            },
        };

        // With no capacity, the compaction also reads each partition again from its input table.
        Statistics statistics = new();
        Cache cache = new(cacheOfNoCapacity ? 0 : 64 * Megabyte);
        using SolariumDb db = SolariumDb.Open(_directory.Combine("db"), Options(hooks, cache, statistics, cacheDataBlocks: true, indexInCache: true));
        SortedDictionary<string, string> model = new(StringComparer.Ordinal);
        for (int table = 0; table < 2; table++)
        {
            for (int i = table; i < KeyCount; i += 2)
                Put(db, model, i, table);

            db.Flush();
        }

        // Half the keys read once: a cache that holds them gives the compaction some of its data blocks, and it reads
        // the others from the files.
        foreach (KeyValuePair<string, string> pair in model.Take(KeyCount / 2))
            Assert.Equal(pair.Value, S(db.Get(B(pair.Key))));

        foreach (LiveFileMetaData file in db.GetLiveFilesMetaData())
            inputs.Add(file.Name.TrimStart('/'));

        Counts before = Counts.Of(statistics);
        Volatile.Write(ref compacting, true);
        db.CompactRange(null, null);
        Volatile.Write(ref compacting, false);
        Assert.Empty(db.DefaultColumnFamily.Version.Level0);

        Assert.Equal(before, Counts.Of(statistics));
        Assert.True(statistics.GetTickerCount(Ticker.CompactReadBytes) > 0);
        Assert.Equal(Interlocked.Read(ref inputBytes), statistics.GetTickerCount(Ticker.CompactReadBytes));

        // Reads after the compaction count again, from the new table.
        ReadAll(db, model, "get");
        Counts after = Counts.Of(statistics) - before;
        Assert.Equal(model.Count, after.DataHit + after.DataMiss);
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Readers_on_many_threads_count_every_lookup_of_a_cache_that_evicts(string environment)
    {
        const int Threads = 4;
        const int ReadsPerThread = 3000;
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = Counted(scope);
        Statistics statistics = new();

        // Room for a few data blocks beside the partition, in one shard: most reads miss, some hit.
        Cache cache = new(48 * 1024, shardBits: 0, highPriorityPoolRatio: 0);
        using SolariumDb db = SolariumDb.Open(_directory.Combine("db"), Options(hooks, cache, statistics, cacheDataBlocks: true, indexInCache: true));
        SortedDictionary<string, string> model = WriteOneTable(db);
        string[] keys = [.. model.Keys];

        using Barrier start = new(Threads);
        Exception? failure = null;
        Thread[] readers = new Thread[Threads];
        for (int t = 0; t < Threads; t++)
        {
            int seed = t;
            readers[t] = new Thread(() =>
            {
                try
                {
                    Random random = new(seed);
                    start.SignalAndWait();
                    for (int n = 0; n < ReadsPerThread; n++)
                    {
                        string key = keys[random.Next(keys.Length)];
                        if (S(db.Get(B(key))) != model[key])
                            throw new InvalidOperationException($"key {key} read another value");
                    }
                }
                catch (Exception e)
                {
                    Interlocked.CompareExchange(ref failure, e, null);
                }
            });
        }

        foreach (Thread reader in readers)
            reader.Start();

        foreach (Thread reader in readers)
            Assert.True(reader.Join(TimeSpan.FromSeconds(60)), "a reader did not finish");

        Assert.Null(failure);
        Counts counts = Counts.Of(statistics);
        Assert.Equal(Threads * ReadsPerThread, counts.IndexHit + counts.IndexMiss);
        Assert.Equal(Threads * ReadsPerThread, counts.DataHit + counts.DataMiss);
        Assert.True(counts.DataHit > 0, "no data block lookup hit");
        Assert.True(counts.DataMiss > 0, "no data block lookup missed");

        // A get reads the block of each data miss from the file, and both partition blocks of each partition miss.
        Assert.Equal(counts.DataMiss, counts.DataReads);
        Assert.Equal(Interlocked.Read(ref _tableReads), (2 * counts.IndexMiss) + counts.DataReads);

        // Each get counts one index, one filter and one data block lookup.
        Assert.Equal(3L * Threads * ReadsPerThread, statistics.GetTickerCount(Ticker.BlockCacheHit) + statistics.GetTickerCount(Ticker.BlockCacheMiss));
    }

    /// <summary>Deletes the temporary directory.</summary>
    public void Dispose() => _directory.Dispose();

    // Counts the reads of table files and their bytes in the test's fields.
    private HookedEnvironment Counted(EnvironmentScope scope) =>
        new(scope.Environment)
        {
            ReadDone = (path, _, bytes) =>
            {
                if (!path.EndsWith(".sst", StringComparison.Ordinal))
                    return;

                Interlocked.Increment(ref _tableReads);
                Interlocked.Add(ref _tableReadBytes, bytes);
            },
        };

    private static DbOptions Options(HookedEnvironment hooks, Cache? cache, Statistics? statistics, bool cacheDataBlocks, bool indexInCache) =>
        new()
        {
            Environment = hooks,
            Statistics = statistics,
            DefaultColumnFamilyOptions = new ColumnFamilyOptions
            {
                BlockCache = cache,
                CacheDataBlocks = cacheDataBlocks,
                CacheIndexAndFilterBlocks = indexInCache,
                Compression = CompressionType.Lz4,
                DisableAutoCompactions = true,
            },
        };

    // KeyCount keys in one level 0 table and nothing in the memtables, so a lookup of a key searches that table only;
    // the table reads of the flush are not counted.
    private SortedDictionary<string, string> WriteOneTable(SolariumDb db)
    {
        SortedDictionary<string, string> model = new(StringComparer.Ordinal);
        for (int i = 0; i < KeyCount; i++)
            Put(db, model, i, version: 1);

        db.Flush();
        Assert.Single(db.DefaultColumnFamily.Version.Level0);
        Interlocked.Exchange(ref _tableReads, 0);
        Interlocked.Exchange(ref _tableReadBytes, 0);
        return model;
    }

    // Reads every key of the model through one read path and checks its value: a Get of each key, one MultiGet of
    // all of them, or an iterator from the first key to the last and back.
    private static void ReadAll(SolariumDb db, SortedDictionary<string, string> model, string path)
    {
        switch (path)
        {
            case "get":
                foreach (KeyValuePair<string, string> pair in model)
                    Assert.Equal(pair.Value, S(db.Get(B(pair.Key))));

                break;
            case "multiget":
            {
                List<byte[]> keys = [.. model.Keys.Select(B)];
                byte[]?[] values = db.MultiGet(keys);
                for (int k = 0; k < keys.Count; k++)
                    Assert.Equal(model[S(keys[k])!], S(values[k]));

                break;
            }
            case "iterator":
            {
                using Iterator iterator = db.NewIterator();
                int count = 0;
                for (iterator.SeekToFirst(); iterator.Valid(); iterator.Next())
                {
                    Assert.Equal(model[S(iterator.Key())!], S(iterator.Value()));
                    count++;
                }

                Assert.Equal(model.Count, count);
                for (iterator.SeekToLast(); iterator.Valid(); iterator.Prev())
                    count--;

                Assert.Equal(0, count);
                break;
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(path), path, "Not a read path.");
        }
    }

    private static void AssertNoLookups(Statistics statistics)
    {
        Assert.Equal(0, statistics.GetTickerCount(Ticker.BlockCacheHit));
        Assert.Equal(0, statistics.GetTickerCount(Ticker.BlockCacheMiss));
    }

    private static void Put(SolariumDb db, SortedDictionary<string, string> model, int i, int version)
    {
        db.Put(Key(i), Value(i, version));
        model[KeyText(i)] = S(Value(i, version))!;
    }

    private static string KeyText(int i) => $"key{i:D6}";

    private static byte[] Key(int i) => B(KeyText(i));

    // Values of about 100 bytes, so a table of KeyCount keys has many data blocks.
    private static byte[] Value(int i, int version) => B($"{KeyText(i)}@{version:D6}|{new string((char)('a' + (i % 26)), 80)}");

    // The counters that the tests compare, read at one moment.
    private readonly record struct Counts(long IndexHit, long IndexMiss, long DataHit, long DataMiss, long DataReads, long DataReadBytes)
    {
        public static Counts Of(Statistics statistics) => new(
            statistics.GetTickerCount(Ticker.BlockCacheIndexHit),
            statistics.GetTickerCount(Ticker.BlockCacheIndexMiss),
            statistics.GetTickerCount(Ticker.BlockCacheDataHit),
            statistics.GetTickerCount(Ticker.BlockCacheDataMiss),
            statistics.GetTickerCount(Ticker.DataBlockReadCount),
            statistics.GetTickerCount(Ticker.DataBlockReadBytes));

        public static Counts operator -(Counts after, Counts before) => new(
            after.IndexHit - before.IndexHit,
            after.IndexMiss - before.IndexMiss,
            after.DataHit - before.DataHit,
            after.DataMiss - before.DataMiss,
            after.DataReads - before.DataReads,
            after.DataReadBytes - before.DataReadBytes);
    }
}
