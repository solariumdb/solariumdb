using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Server.Time;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;
using Solarium.Tests;

namespace Solarium.Kahuna.Tests;

/// <summary>
/// The store reads time from the clock of the node that owns it, as the RocksDB backend does since Kahuna 1.21: the
/// age cutoff of the revision prune is the node's wall time, and the prune's time budget is measured on the node's
/// elapsed time. A simulation moves both, so a store that read the process clock would prune at other moments than
/// the simulation decides. The provider passes the node's clock from its configuration, and a restore passes it to
/// <c>OpenAt</c>.
/// </summary>
public sealed class TestBackendNodeClock : IDisposable
{
    private static readonly TimeSpan Age = TimeSpan.FromHours(1);

    private readonly TempDirectory _directory = new();

    /// <summary>Deletes the test's directory.</summary>
    public void Dispose() => _directory.Dispose();

    // Revisions committed 120 and 90 minutes ago and one minute ago. On the process clock, a one-hour age cutoff
    // lies between the second and the third, so only the first goes. Three hours ahead, the cutoff lies after the
    // third, so the first two go.
    [Fact]
    public void The_age_cutoff_of_the_prune_is_the_wall_time_of_the_node_clock()
    {
        using (SolariumPersistenceBackend system = new(_directory.Combine("system"), "v1"))
            Assert.Equal(1, PruneOldRevisions(system));

        using SolariumPersistenceBackend ahead = new(_directory.Combine("ahead"), "v1", clock: ThreeHoursAhead());
        Assert.Equal(2, PruneOldRevisions(ahead));
    }

    // Each read of the node's elapsed time passes an hour, so a ten-minute budget is spent at its first check, which
    // comes before the second key. On the process clock the same pass visits every key.
    [Fact]
    public void The_time_budget_of_the_prune_runs_on_the_node_clock()
    {
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        string[] keys = ["budget/a", "budget/b", "budget/c"];
        foreach (string name in new[] { "system", "racing" })
        {
            NodeClock? clock = name == "racing" ? new NodeClock(new SteppedTickSource(TimeSpan.FromHours(1)), DateTimeOffset.UtcNow) : null;
            using SolariumPersistenceBackend backend = new(_directory.Combine(name), "v1", clock: clock);
            foreach (string key in keys)
                Assert.True(backend.StoreKeyValues([Value(key, 1, now - 120_000), Value(key, 2, now - 110_000)]));

            Assert.True(backend.PruneKeyValueRevisions(keys, 0, TimeSpan.FromSeconds(30), 1_000_000, HLCTimestamp.Zero, TimeSpan.FromMinutes(10), out RevisionPruneResult result));
            if (clock is null)
            {
                Assert.Equal(keys.Length, result.KeysVisited);
                Assert.False(result.TimeBudgetExhausted);
            }
            else
            {
                Assert.Equal(1, result.KeysVisited);
                Assert.True(result.TimeBudgetExhausted);
                Assert.Equal(keys.Length - 1, result.RemainingKeys!.Count);
            }
        }
    }

    [Fact]
    public void The_provider_opens_the_store_on_the_clock_of_the_node()
    {
        SolariumPersistenceBackendProvider provider = new();
        using (SolariumPersistenceBackend opened = (SolariumPersistenceBackend)provider.Open(new PersistenceBackendContext
        {
            StoragePath = _directory.Combine("node"),
            StorageRevision = "v1",
            Configuration = new KahunaConfiguration { Clock = ThreeHoursAhead() },
            Logger = NullLogger.Instance,
        }))
            Assert.Equal(2, PruneOldRevisions(opened));

        using (SolariumPersistenceBackend restored = (SolariumPersistenceBackend)provider.OpenAt(_directory.Combine("restore"), "v1", NullLogger.Instance, ThreeHoursAhead()))
            Assert.Equal(2, PruneOldRevisions(restored));

        using SolariumPersistenceBackend withoutClock = (SolariumPersistenceBackend)provider.OpenAt(_directory.Combine("restore-system"), "v1", NullLogger.Instance);
        Assert.Equal(1, PruneOldRevisions(withoutClock));
    }

    // A clock whose wall time is three hours ahead of the process clock, and whose elapsed time stands still.
    private static NodeClock ThreeHoursAhead() => new(new SteppedTickSource(TimeSpan.Zero), DateTimeOffset.UtcNow.AddHours(3));

    // Writes three revisions of one key and prunes it by age. Returns the revisions that the prune deleted.
    private static int PruneOldRevisions(IPersistenceBackend backend)
    {
        const string key = "age/chain";
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Assert.True(backend.StoreKeyValues([Value(key, 1, now - (long)TimeSpan.FromMinutes(120).TotalMilliseconds)]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, now - (long)TimeSpan.FromMinutes(90).TotalMilliseconds)]));
        Assert.True(backend.StoreKeyValues([Value(key, 3, now - (long)TimeSpan.FromMinutes(1).TotalMilliseconds)]));

        Assert.True(backend.PruneKeyValueRevisions([key], 0, Age, 10_000, HLCTimestamp.Zero, out RevisionPruneResult result));
        Assert.NotNull(backend.GetKeyValueRevision(key, 3));
        return result.RevisionsDeleted;
    }

    private static PersistenceRequestItem Value(string key, long revision, long physical) =>
        new(key, [(byte)revision], revision, 0, 0, 0, 0, 0, 0, 0, physical, 0, (int)KeyValueState.Set);

    /// <summary>A tick source that moves by a fixed step at each read, in ticks of 100 ns.</summary>
    private sealed class SteppedTickSource(TimeSpan step) : IMonotonicTickSource
    {
        private long _ticks;

        /// <inheritdoc/>
        public long Frequency => TimeSpan.TicksPerSecond;

        /// <inheritdoc/>
        public long GetTimestamp() => Interlocked.Add(ref _ticks, step.Ticks);
    }
}
