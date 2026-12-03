using System.Text;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Solarium.Storage;
using Solarium.Tests;

namespace Solarium.Kahuna.Tests;

/// <summary>
/// A persistent range scan through a whole Kahuna node on Solarium, over keys where one key is a proper prefix of
/// another ("x", "x_a", "x_a_ci", "x_b"). The scan merges the resident entries of the actor with the pages of the
/// store, and the store pages include the writes still queued for the background writer. Each page size must return
/// each key once and in key order, and come to its end: with no resident entry (a node started again on the store),
/// with resident entries, with queued writes, and after the flush of those writes. Ported from Kahuna's
/// <c>TestPrefixKeyRangeScanOnRocksDbNode</c>.
/// </summary>
public sealed class TestPrefixKeyRangeScanOnNode : IDisposable
{
    private const string Prefix = "pkscan/";
    private const string Revision = "prefix-key-scan";

    private static readonly int[] PageSizes = [1, 2, 3, 1000];

    private readonly TempDirectory _directory = new();

    public void Dispose() => _directory.Dispose();

    private EmbeddedKahunaOptions Options(IStorageEnvironment environment)
    {
        StorageProviders providers = StorageProviders.CreateDefault();
        providers.Register(new SolariumPersistenceBackendProvider(environment));
        return new EmbeddedKahunaOptions
        {
            Storage = SolariumPersistenceBackendProvider.TypeName,
            StoragePath = _directory.Combine("store"),
            StorageRevision = Revision,
            StorageProviders = providers,
            WalStorage = "memory",
            InitialPartitions = 1,

            // The background writer flushes only when the test asks it to, so a write stays queued until then.
            DirtyObjectsWriterDelay = 600_000,
            CheckpointInterval = TimeSpan.FromHours(1),

            // A start that finds no leader fails its test. By default it waits without end, and the run hangs.
            StartupLeaderWait = TimeSpan.FromSeconds(60),
        };
    }

    private static async Task Set(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task<ReadOnlyKeyValueEntry> Get(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.NotNull(entry);
        return entry;
    }

    private static async Task<List<(string Key, string Value)>> Scan(IKahuna kahuna, int pageSize, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));

        List<(string, string)> rows = [];
        await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, Prefix, null, true, null, false, pageSize, readTimestamp, KeyValueDurability.Persistent, timeout.Token))
        {
            rows.Add((key, Encoding.UTF8.GetString(entry.Value!)));
            Assert.True(rows.Count <= 100, "the scan returned more rows than the range holds");
        }

        return rows;
    }

    private static async Task AssertEveryPageSize(IKahuna kahuna, List<(string, string)> expected, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        foreach (int pageSize in PageSizes)
            Assert.Equal(expected, await Scan(kahuna, pageSize, readTimestamp, ct));
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public async Task A_persistent_range_scan_over_keys_that_are_prefixes_of_each_other_returns_each_key_once_in_key_order(string environment)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using EnvironmentScope scope = Environments.Create(environment);

        await using (EmbeddedKahunaNode writer = new(Options(scope.Environment)))
        {
            await writer.StartAsync(ct);

            foreach (string name in (string[])["x", "x_a", "x_b", "x_a_ci"])
                await Set(writer.Kahuna, Prefix + "db:" + name, name, ct);

            await writer.FlushAsync();
        }

        // A node with nothing in memory: the log is not kept across the restart, so every row of the scan comes from
        // the store.
        await using EmbeddedKahunaNode node = new(Options(scope.Environment));
        await node.StartAsync(ct);

        IKahuna kahuna = node.Kahuna;

        List<(string, string)> expected =
        [
            (Prefix + "db:x", "x"), (Prefix + "db:x_a", "x_a"), (Prefix + "db:x_a_ci", "x_a_ci"), (Prefix + "db:x_b", "x_b")
        ];

        await AssertEveryPageSize(kahuna, expected, HLCTimestamp.Zero, ct);

        // Point reads make "x" and "x_a" resident in the actor's store.
        await Get(kahuna, Prefix + "db:x", ct);
        await Get(kahuna, Prefix + "db:x_a", ct);

        await AssertEveryPageSize(kahuna, expected, HLCTimestamp.Zero, ct);

        // Writes that stay queued for the background writer: a new key inside the group and a new revision of the
        // shortest key.
        await Set(kahuna, Prefix + "db:x_a_b", "x_a_b", ct);
        await Set(kahuna, Prefix + "db:x", "x2", ct);

        List<(string, string)> afterWrites =
        [
            (Prefix + "db:x", "x2"), (Prefix + "db:x_a", "x_a"), (Prefix + "db:x_a_b", "x_a_b"),
            (Prefix + "db:x_a_ci", "x_a_ci"), (Prefix + "db:x_b", "x_b")
        ];

        await AssertEveryPageSize(kahuna, afterWrites, HLCTimestamp.Zero, ct);

        // A snapshot scan at the time of the last write reads the same rows through the as-of projection.
        HLCTimestamp lastWrite = (await Get(kahuna, Prefix + "db:x", ct)).LastModified;
        await AssertEveryPageSize(kahuna, afterWrites, lastWrite, ct);

        await node.FlushAsync();

        await AssertEveryPageSize(kahuna, afterWrites, HLCTimestamp.Zero, ct);
        await AssertEveryPageSize(kahuna, afterWrites, lastWrite, ct);
    }
}
