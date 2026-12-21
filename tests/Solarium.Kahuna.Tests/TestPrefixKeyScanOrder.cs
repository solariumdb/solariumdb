using System.Diagnostics.Metrics;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;
using Solarium.Tests;

namespace Solarium.Kahuna.Tests;

/// <summary>
/// Scans over keys where one key is a proper prefix of another ("x", "x_a", "x_a_ci", "x_b"). The store keeps a key as
/// rows named "key~suffix", so the head of "x" sorts after every row of "x_a": '_' sorts below '~'. Each scan must
/// still return the first keys of its range in key order, so that a caller that pages from the last key of the
/// previous page reads each key once and comes to the end. Each check runs on the memtable, on table files after a
/// compaction, and on the store opened again. Ported from Kahuna's <c>TestPrefixKeyScanOrder</c>.
/// </summary>
public sealed class TestPrefixKeyScanOrder : IDisposable
{
    private readonly TempDirectory _directory = new();

    public void Dispose() => _directory.Dispose();

    private SolariumPersistenceBackend Open(EnvironmentScope scope) =>
        new(_directory.Combine("store"), "v1", NullLogger.Instance, scope.Environment);

    // Writes once, then runs the checks on the memtable, on table files after a compaction, and on the store opened
    // again.
    private void InEveryStoreState(EnvironmentScope scope, Action<SolariumPersistenceBackend> write, Action<SolariumPersistenceBackend> check)
    {
        using (SolariumPersistenceBackend store = Open(scope))
        {
            write(store);
            check(store);

            store.CompactKeyValuesForTesting();
            check(store);
        }

        using SolariumPersistenceBackend reopened = Open(scope);
        check(reopened);
    }

    private static PersistenceRequestItem KeyValueItem(string key, long revision, long lastModifiedPhysical) =>
        new(key, Encoding.UTF8.GetBytes(key + "@" + revision), revision, 0, 0, 0, 0, 0, 0, 0, lastModifiedPhysical, 0, (int)KeyValueState.Set);

    private static PersistenceRequestItem LockItem(string resource) =>
        new(resource, Encoding.UTF8.GetBytes("owner-" + resource), 1, 0, 1000, 0, 0, 0, 0, 0, 1, 0, (int)LockState.Locked);

    private static List<string> Keys<TRow>(List<(string, TRow)> page) => [.. page.Select(static p => p.Item1)];

    private static List<(string, ReadOnlyKeyValueEntry)> Page(
        SolariumPersistenceBackend store, string prefix, string? startKey, string? endKey, bool endInclusive, int limit)
    {
        KeyValueScanTally tally = default;
        return store.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, ref tally);
    }

    // Pages a range the way Kahuna's range scan does: the first page starts at the prefix, each later page starts at
    // the last key of the page before it (the seek is inclusive) and leaves out the keys at or below that key.
    private static List<string> DrainRange(SolariumPersistenceBackend store, string prefix, string? endKey, bool endInclusive, int pageSize)
    {
        List<string> keys = [];
        string? cursor = null;

        for (int pages = 0; ; pages++)
        {
            Assert.True(pages <= 10_000, "the range scan did not come to its end");

            int requested = cursor is null ? pageSize : pageSize + 1;
            List<(string, ReadOnlyKeyValueEntry)> page = Page(store, prefix, cursor, endKey, endInclusive, requested);

            foreach ((string key, ReadOnlyKeyValueEntry _) in page)
                if (cursor is null || string.CompareOrdinal(key, cursor) > 0)
                    keys.Add(key);

            if (page.Count < requested)
                return keys;

            cursor = page[^1].Item1;
        }
    }

    private static List<string> DrainKeyValueFamily(SolariumPersistenceBackend store, int pageSize)
    {
        List<string> keys = [];
        string? cursor = null;

        for (int pages = 0; ; pages++)
        {
            Assert.True(pages <= 10_000, "the whole-family scan did not come to its end");

            KeyValueScanPage page = store.ScanKeyValues(cursor, pageSize);
            Assert.True(page.Items.Count <= pageSize);

            keys.AddRange(page.Items.Select(static i => i.Item1));

            if (page.NextCursor is null)
                return keys;

            Assert.Equal(page.Items[^1].Item1, page.NextCursor);
            cursor = page.NextCursor;
        }
    }

    private static List<string> DrainLockFamily(SolariumPersistenceBackend store, int pageSize)
    {
        List<string> resources = [];
        string? cursor = null;

        for (int pages = 0; ; pages++)
        {
            Assert.True(pages <= 10_000, "the whole-family lock scan did not come to its end");

            LockScanPage page = store.ScanLocks(cursor, pageSize);
            Assert.True(page.Items.Count <= pageSize);

            resources.AddRange(page.Items.Select(static i => i.Item1));

            if (page.NextCursor is null)
                return resources;

            cursor = page.NextCursor;
        }
    }

    /// <summary>
    /// The key set that Kahuna's range scan returned as "x, x_a, x_a_ci, x_a, x_b, x", and that never came to an end
    /// with a page size of one.
    /// </summary>
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Range_pages_over_keys_that_are_prefixes_of_each_other_return_each_key_once_in_key_order(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        List<string> expected = ["p/x", "p/x_a", "p/x_a_ci", "p/x_b"];

        InEveryStoreState(
            scope,
            static store =>
            {
                Assert.True(store.StoreKeyValues([
                    KeyValueItem("p/x", 1, 1), KeyValueItem("p/x_a", 1, 1), KeyValueItem("p/x_b", 1, 1),
                    KeyValueItem("p/x_a_ci", 1, 1), KeyValueItem("q/x", 1, 1)
                ]));
                Assert.True(store.StoreLocks([.. ((string[])["p/x", "p/x_a", "p/x_b", "p/x_a_ci", "q/x"]).Select(LockItem)]));
            },
            store =>
            {
                foreach (int pageSize in (int[])[1, 2, 3, 4, 100])
                {
                    Assert.Equal(expected, DrainRange(store, "p", null, false, pageSize));
                    Assert.Equal(expected.Take(pageSize), Keys(Page(store, "p", null, null, false, pageSize)));

                    // A page that starts inside the group leaves out the proper prefix of its start key, whose head
                    // sorts after the rows of the start key.
                    Assert.Equal(expected.Skip(1).Take(pageSize), Keys(Page(store, "p", "p/x_a", null, false, pageSize)));
                    Assert.Equal(expected.Skip(2).Take(pageSize), Keys(Page(store, "p", "p/x_a_", null, false, pageSize)));

                    // The end bound cuts the group in the middle.
                    Assert.Equal(["p/x", "p/x_a"], DrainRange(store, "p", "p/x_a", true, pageSize));
                    Assert.Equal(["p/x"], DrainRange(store, "p", "p/x_a", false, pageSize));
                    Assert.Equal(["p/x", "p/x_a", "p/x_a_ci"], DrainRange(store, "p", "p/x_b", false, pageSize));

                    Assert.Equal([.. expected, "q/x"], DrainKeyValueFamily(store, pageSize));
                    Assert.Equal([.. expected, "q/x"], DrainLockFamily(store, pageSize));
                }

                Assert.Equal(expected, Keys(store.GetKeyValueByPrefix("p")));
                Assert.Equal(expected, [.. store.GetKeyValueByPrefixAtOrBefore("p", new HLCTimestamp(0, 10, 0)).Select(static r => r.Key)]);
            });
    }

    /// <summary>
    /// An inclusive end bound equal to the start key, on a key with a longer key that starts with it: the walk meets
    /// the rows of "a/x" first, which are past the bound, so the head of "a" itself has to be read directly.
    /// </summary>
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void An_inclusive_end_bound_equal_to_the_start_key_returns_the_key_when_a_longer_key_starts_with_it(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);

        InEveryStoreState(
            scope,
            static store => Assert.True(store.StoreKeyValues([KeyValueItem("a", 1, 1), KeyValueItem("a/x", 1, 1), KeyValueItem("a/y", 1, 1)])),
            static store =>
            {
                Assert.Equal(["a"], Keys(Page(store, "a", "a", "a", true, 100)));
                Assert.Empty(Page(store, "a", "a", "a", false, 100));
                Assert.Equal(["a", "a/x"], Keys(Page(store, "a", null, "a/x", true, 100)));
                Assert.Equal(["a"], Keys(Page(store, "a", null, "a/x", true, 1)));
            });
    }

    /// <summary>
    /// Each head that a scan reads directly, after its walk passed it, counts in
    /// <c>kahuna.scan.passed_head_lookups_total</c>, and each one that exists in <c>kahuna.scan.passed_heads_found_total</c>,
    /// as the batched reads of the RocksDB backend count. A scan with no head to read records nothing.
    /// </summary>
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void The_heads_that_a_scan_reads_after_its_walk_count_in_the_scan_metrics(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumPersistenceBackend store = Open(scope);
        Assert.True(store.StoreKeyValues([KeyValueItem("a", 1, 1), KeyValueItem("a/x", 1, 1), KeyValueItem("b/x", 1, 1)]));

        Assert.Equal((1, 1), CountPassedHeadLookups(() => Assert.Equal(["a"], Keys(Page(store, "a", "a", "a", true, 100)))));
        Assert.Equal((1, 0), CountPassedHeadLookups(() => Assert.Empty(Page(store, "b", "b", "b", true, 100))));
        Assert.Equal((0, 0), CountPassedHeadLookups(() => Assert.Empty(Page(store, "a", "a", "a", false, 100))));
    }

    // The passed-head lookups and the heads found that the scan records on the calling thread: other tests that run at
    // the same time record on their own threads.
    private static (long Lookups, long Found) CountPassedHeadLookups(Action scan)
    {
        int thread = Environment.CurrentManagedThreadId;
        long lookups = 0;
        long found = 0;
        using MeterListener listener = new();
        listener.InstrumentPublished = static (instrument, owner) =>
        {
            if (instrument.Meter.Name == "Kahuna" && instrument.Name is "kahuna.scan.passed_head_lookups_total" or "kahuna.scan.passed_heads_found_total")
                owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        {
            if (Environment.CurrentManagedThreadId != thread)
                return;

            if (instrument.Name == "kahuna.scan.passed_head_lookups_total")
                lookups += value;
            else
                found += value;
        });
        listener.Start();
        scan();
        return (lookups, found);
    }

    /// <summary>
    /// The plain and as-of prefix scans cap their result at <see cref="KeyValueScanLimits.MaxPrefixScanResults"/> keys.
    /// The walk meets 4,096 heads of "c/a_..." before the head of "c/a", which is the first key of the prefix. The
    /// capped result must still be the first keys in key order, and the as-of image of the key read directly must come
    /// from its history when its head is newer than the read.
    /// </summary>
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Capped_prefix_scans_keep_the_first_keys_in_key_order(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        int cap = KeyValueScanLimits.MaxPrefixScanResults;
        List<string> expected = ["c/a", .. Enumerable.Range(0, cap - 1).Select(static i => $"c/a_{i:D5}")];

        InEveryStoreState(
            scope,
            store =>
            {
                Assert.True(store.StoreKeyValues([.. Enumerable.Range(0, cap + 100).Select(static i => KeyValueItem($"c/a_{i:D5}", 1, 1))]));

                // "c/a" has a revision at time 10 and its head at time 30.
                Assert.True(store.StoreKeyValues([KeyValueItem("c/a", 1, 10)]));
                Assert.True(store.StoreKeyValues([KeyValueItem("c/a", 2, 30)]));
            },
            store =>
            {
                Assert.Equal(expected, Keys(store.GetKeyValueByPrefix("c")));

                List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> asOf =
                    store.GetKeyValueByPrefixAtOrBefore("c", new HLCTimestamp(0, 20, 0));

                Assert.Equal(expected, [.. asOf.Select(static r => r.Key)]);
                Assert.Equal(2, asOf[0].Current.Revision);
                Assert.NotNull(asOf[0].Snapshot);
                Assert.Equal(1, asOf[0].Snapshot!.Revision);
            });
    }

    /// <summary>
    /// Random keys over an alphabet that has bytes below '~', '~' itself, the bytes of "~CURRENT", a byte above '~'
    /// and a two-byte UTF-8 character, with fixed keys that exercise each kind of passed head. Every tenth key has
    /// twelve revisions, so the walk also jumps deep revision blocks. Each page of each scan is compared with a model
    /// of the key order: range pages from many start keys, bounded pages, every drain of the range, prefix and
    /// whole-family scans, and the lock family.
    /// </summary>
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Every_scan_page_matches_the_key_order_model(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);

        Random random = new(20261202);
        string[] alphabet = ["a", "b", "_", "/", "~", "C", "U", "\u007f", "é"];

        SortedSet<string> keySet = new(StringComparer.Ordinal)
        {
            "r/", "r/x", "r/x_a", "r/x_a_ci", "r/x_b", "r/x/", "r/x/y", "r/x\u007f", "r/xé", "r/x~", "r/x~C", "r/x~C_",
            "r/x~CU", "r/x~CU/", "r/x~CURREN", "r/x~CURREN_", "r", "r~", "q/a", "s/a"
        };

        while (keySet.Count < 320)
        {
            StringBuilder key = new("r/");
            int length = random.Next(1, 6);
            for (int i = 0; i < length; i++)
                key.Append(alphabet[random.Next(alphabet.Length)]);
            keySet.Add(key.ToString());
        }

        List<string> allKeys = [.. keySet];
        List<string> inRange = [.. allKeys.Where(static k => k.StartsWith("r/", StringComparison.Ordinal))];
        List<string> nested = [.. inRange.Where(static k => k.StartsWith("r/x", StringComparison.Ordinal))];
        Dictionary<string, long> lastRevision = new(StringComparer.Ordinal);

        int[] pageSizes = [1, 2, 3, 5, 8, 64, 1000];

        List<string?> starts = [null, "r/", "r/x", "r/x_a", "r/x_a_", "r/x~", "r/x~C", "r/x~CU", "r/x\u007f", "r/~", "r/zz"];
        for (int i = 0; i < 40; i++)
            starts.Add(inRange[random.Next(inRange.Count)]);

        List<(string Start, string End, bool EndInclusive, int PageSize)> bounded = [];
        for (int i = 0; i < 300; i++)
            bounded.Add((inRange[random.Next(inRange.Count)], inRange[random.Next(inRange.Count)], random.Next(2) == 0, pageSizes[random.Next(pageSizes.Length)]));

        InEveryStoreState(
            scope,
            store =>
            {
                for (int revision = 1; revision <= 12; revision++)
                {
                    List<PersistenceRequestItem> batch = [];
                    for (int i = 0; i < allKeys.Count; i++)
                    {
                        int revisions = i % 10 == 0 ? 12 : 1 + i % 3;
                        if (revision > revisions)
                            continue;

                        batch.Add(KeyValueItem(allKeys[i], revision, revision));
                        lastRevision[allKeys[i]] = revision;
                    }

                    if (batch.Count > 0)
                        Assert.True(store.StoreKeyValues(batch));
                }

                Assert.True(store.StoreLocks([.. allKeys.Select(LockItem)]));
            },
            store =>
            {
                foreach (int pageSize in pageSizes)
                {
                    // Each page holds the first pageSize keys at or above its start key, in key order, at their last
                    // revision.
                    foreach (string? start in starts)
                    {
                        List<(string, ReadOnlyKeyValueEntry)> page = Page(store, "r/", start, null, false, pageSize);

                        Assert.Equal(inRange.Where(k => start is null || string.CompareOrdinal(k, start) >= 0).Take(pageSize), Keys(page));
                        foreach ((string key, ReadOnlyKeyValueEntry entry) in page)
                            Assert.Equal(lastRevision[key], entry.Revision);
                    }

                    Assert.Equal(inRange, DrainRange(store, "r/", null, false, pageSize));
                    Assert.Equal(nested, DrainRange(store, "r/x", null, false, pageSize));
                    Assert.Equal(allKeys, DrainKeyValueFamily(store, pageSize));
                    Assert.Equal(allKeys, DrainLockFamily(store, pageSize));
                }

                foreach ((string start, string end, bool endInclusive, int pageSize) in bounded)
                {
                    IEnumerable<string> expected = inRange
                        .Where(k => string.CompareOrdinal(k, start) >= 0)
                        .Where(k => string.CompareOrdinal(k, end) < 0 || (endInclusive && k == end))
                        .Take(pageSize);

                    Assert.Equal(expected, Keys(Page(store, "r/", start, end, endInclusive, pageSize)));
                }

                Assert.Equal(inRange, Keys(store.GetKeyValueByPrefix("r/")));
                Assert.Equal(inRange, [.. store.GetKeyValueByPrefixAtOrBefore("r/", new HLCTimestamp(0, 100, 0)).Select(static r => r.Key)]);
            });
    }

    /// <summary>
    /// The store walks keys in UTF-8 byte order, which puts a supplementary character after the characters from
    /// U+E000 to U+FFFF. A page that the backend sorts, because a proper prefix of a key came after the key in the
    /// walk, keeps that order.
    /// </summary>
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_sorted_page_keeps_the_byte_order_of_the_walk(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);

        InEveryStoreState(
            scope,
            static store => Assert.True(store.StoreKeyValues([
                KeyValueItem("u/x", 1, 1), KeyValueItem("u/x_a", 1, 1), KeyValueItem("u/x_\uE000", 1, 1), KeyValueItem("u/x_\U0001F600", 1, 1)
            ])),
            static store =>
            {
                Assert.Equal(["u/x", "u/x_a", "u/x_\uE000", "u/x_\U0001F600"], Keys(Page(store, "u", null, null, false, 100)));
                Assert.Equal(["u/x", "u/x_a", "u/x_\uE000"], Keys(Page(store, "u", null, null, false, 3)));
            });
    }
}
