using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kommander.Time;
using Solarium.Tests;

namespace Solarium.Kahuna.Tests;

/// <summary>
/// Age retention says how far back the persisted history stays readable. A revision is what a read sees from
/// its own commit until the commit of the revision that replaces it, so its age counts from the replacement:
/// the newest revision committed before the cutoff, and every newer one, is kept, and only revisions below it
/// go by age. A prune that stops on its delete budget takes the oldest rows first, so it leaves no hole under
/// the floor it records. Ported from Kahuna's <c>TestRevisionAgeRetentionBoundary</c> and the store part of
/// <c>TestSnapshotReadBelowPrunedHistory.PruneThatStopsOnItsDeleteBudget_LeavesNoHoleBelowTheFloorItRecords</c>.
/// </summary>
public sealed class TestRevisionAgeRetentionBoundary : IDisposable
{
    private static readonly TimeSpan Age = TimeSpan.FromHours(1);

    private readonly TempDirectory _directory = new();

    private readonly SolariumPersistenceBackend backend;

    public TestRevisionAgeRetentionBoundary()
    {
        backend = new SolariumPersistenceBackend(_directory.Path, "v1");
    }

    public void Dispose()
    {
        backend.Dispose();
        _directory.Dispose();
    }

    private static long NowMs => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    private static long MinutesAgo(double minutes) => NowMs - (long)TimeSpan.FromMinutes(minutes).TotalMilliseconds;

    private static HLCTimestamp At(long physical) => new(0, physical, 0);

    private static PersistenceRequestItem Value(string key, long revision, long physical) =>
        new(key, [(byte)revision], revision, 0, 0, 0, 0, 0, 0, 0, physical, 0, (int)KeyValueState.Set);

    private RevisionPruneResult Prune(IReadOnlyCollection<string>? keys, TimeSpan age, int count = 0, int batchSize = 10_000, HLCTimestamp floor = default)
    {
        Assert.True(backend.PruneKeyValueRevisions(keys, count, age, batchSize, floor, out RevisionPruneResult result));
        return result;
    }

    private void AssertReadSees(string key, long readPhysical, long expectedRevision)
    {
        ReadOnlyKeyValueEntry? entry = backend.GetKeyValueRevisionAtOrBefore(key, long.MaxValue, At(readPhysical));
        Assert.NotNull(entry);
        Assert.Equal(expectedRevision, entry.Revision);
        Assert.NotNull(entry.Value);
        Assert.Equal((byte)expectedRevision, Assert.Single(entry.Value));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OldValueOverwrittenInsideTheWindow_StaysReadableBelowTheOverwrite(bool sweep)
    {
        const string key = "age/overwritten";

        Assert.True(backend.StoreKeyValues([Value(key, 1, MinutesAgo(120))]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, MinutesAgo(1))]));

        RevisionPruneResult result = Prune(sweep ? null : [key], Age);

        Assert.Equal(0, result.RevisionsDeleted);
        Assert.Equal(0, result.FloorViolations);

        // Five minutes ago the key still held its first value.
        AssertReadSees(key, MinutesAgo(5), expectedRevision: 1);
        AssertReadSees(key, NowMs, expectedRevision: 2);

        // The scan form of the same read resolves the same revision.
        List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> rows =
            backend.GetKeyValueByPrefixAtOrBefore("age", At(MinutesAgo(5)));

        (string scannedKey, _, ReadOnlyKeyValueEntry? snapshot) = Assert.Single(rows);
        Assert.Equal(key, scannedKey);
        Assert.NotNull(snapshot);
        Assert.Equal(1, snapshot.Revision);
    }

    [Fact]
    public void RevisionsReplacedBeforeTheCutoff_Go_AndTheOneVisibleAtTheCutoffStays()
    {
        const string key = "age/chain";

        // 1 and 2 were each replaced more than an hour ago. 3 was committed before the cutoff and
        // replaced inside the window, so it is what a read at the cutoff sees. 4 and 5 are inside it.
        Assert.True(backend.StoreKeyValues([Value(key, 1, MinutesAgo(240))]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, MinutesAgo(180))]));
        Assert.True(backend.StoreKeyValues([Value(key, 3, MinutesAgo(120))]));
        Assert.True(backend.StoreKeyValues([Value(key, 4, MinutesAgo(30))]));
        Assert.True(backend.StoreKeyValues([Value(key, 5, MinutesAgo(10))]));

        RevisionPruneResult result = Prune([key], Age);

        Assert.Equal(2, result.RevisionsDeleted);
        Assert.Null(backend.GetKeyValueRevision(key, 1));
        Assert.Null(backend.GetKeyValueRevision(key, 2));

        AssertReadSees(key, MinutesAgo(59), expectedRevision: 3);
        AssertReadSees(key, MinutesAgo(31), expectedRevision: 3);
        AssertReadSees(key, MinutesAgo(20), expectedRevision: 4);
        AssertReadSees(key, MinutesAgo(5), expectedRevision: 5);

        // Nothing changed, so a second pass has nothing more to take.
        Assert.Equal(0, Prune([key], Age).RevisionsDeleted);
        Assert.NotNull(backend.GetKeyValueRevision(key, 3));
    }

    [Fact]
    public void EveryRevisionOlderThanTheCutoff_LeavesOnlyTheCurrentRevision()
    {
        const string key = "age/all-old";

        for (long revision = 1; revision <= 4; revision++)
            Assert.True(backend.StoreKeyValues([Value(key, revision, MinutesAgo(300 - revision))]));

        RevisionPruneResult result = Prune([key], Age);

        // The current revision is itself older than the cutoff: it answers every read in the window.
        Assert.Equal(3, result.RevisionsDeleted);
        for (long revision = 1; revision <= 3; revision++)
            Assert.Null(backend.GetKeyValueRevision(key, revision));

        Assert.NotNull(backend.GetKeyValueRevision(key, 4));
        AssertReadSees(key, MinutesAgo(59), expectedRevision: 4);
    }

    [Fact]
    public void HoldOlderThanTheCutoff_KeepsItsOwnBoundary_AndAgeTakesWhatLiesBelow()
    {
        const string key = "age/hold-older";

        Assert.True(backend.StoreKeyValues([Value(key, 1, MinutesAgo(300))]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, MinutesAgo(240))]));
        Assert.True(backend.StoreKeyValues([Value(key, 3, MinutesAgo(120))]));
        Assert.True(backend.StoreKeyValues([Value(key, 4, MinutesAgo(10))]));

        // The hold reads at three hours ago and sees revision 2; the age cutoff alone would keep 3.
        long hold = MinutesAgo(180);
        RevisionPruneResult result = Prune([key], Age, floor: At(hold));

        Assert.Equal(1, result.RevisionsDeleted);
        Assert.Equal(0, result.FloorViolations);
        Assert.Null(backend.GetKeyValueRevision(key, 1));

        AssertReadSees(key, hold, expectedRevision: 2);
        AssertReadSees(key, MinutesAgo(30), expectedRevision: 3);
    }

    [Fact]
    public void HoldInsideTheWindow_DoesNotLetAgeTakeTheRevisionVisibleAtTheCutoff()
    {
        const string key = "age/hold-newer";

        Assert.True(backend.StoreKeyValues([Value(key, 1, MinutesAgo(240))]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, MinutesAgo(120))]));
        Assert.True(backend.StoreKeyValues([Value(key, 3, MinutesAgo(40))]));
        Assert.True(backend.StoreKeyValues([Value(key, 4, MinutesAgo(10))]));

        // The hold sees revision 3. The cutoff, an hour ago, sees revision 2: the older boundary wins.
        RevisionPruneResult result = Prune([key], Age, floor: At(MinutesAgo(20)));

        Assert.Equal(1, result.RevisionsDeleted);
        Assert.Null(backend.GetKeyValueRevision(key, 1));

        AssertReadSees(key, MinutesAgo(50), expectedRevision: 2);
        AssertReadSees(key, MinutesAgo(20), expectedRevision: 3);
    }

    [Fact]
    public void Memo_SkipsTheKeptBoundary_UntilItsSuccessorPassesTheCutoff()
    {
        const string key = "age/memo";
        TimeSpan age = TimeSpan.FromSeconds(2);

        Assert.True(backend.StoreKeyValues([Value(key, 1, MinutesAgo(120))]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, NowMs)]));

        // The first visit walks and keeps the boundary. The row it kept is far older than the
        // cutoff, and that alone must not send the key back to a walk on every pass.
        RevisionPruneResult first = Prune([key], age);
        Assert.Equal(0, first.KeysSkipped);
        Assert.Equal(0, first.RevisionsDeleted);

        RevisionPruneResult second = Prune([key], age);
        Assert.Equal(1, second.KeysSkipped);
        Assert.Equal(0, second.RevisionsDeleted);

        // Once the overwrite is older than the cutoff the old value is out of the window.
        Thread.Sleep(age + TimeSpan.FromMilliseconds(250));

        RevisionPruneResult third = Prune([key], age);
        Assert.Equal(0, third.KeysSkipped);
        Assert.Equal(1, third.RevisionsDeleted);
        Assert.Null(backend.GetKeyValueRevision(key, 1));
        Assert.NotNull(backend.GetKeyValueRevision(key, 2));
    }

    [Fact]
    public void Sweep_GoesIdleOverAKeptBoundary_AndWakesWhenItsSuccessorPassesTheCutoff()
    {
        const string key = "age/sweep-idle";
        TimeSpan age = TimeSpan.FromSeconds(2);

        Assert.True(backend.StoreKeyValues([Value(key, 1, MinutesAgo(120))]));
        Assert.True(backend.StoreKeyValues([Value(key, 2, NowMs)]));

        Assert.False(Prune(null, age).SweepIdle);
        Assert.True(Prune(null, age).SweepIdle);
        Assert.NotNull(backend.GetKeyValueRevision(key, 1));

        Thread.Sleep(age + TimeSpan.FromMilliseconds(250));

        RevisionPruneResult woken = Prune(null, age);
        Assert.False(woken.SweepIdle);
        Assert.Equal(1, woken.RevisionsDeleted);
        Assert.Null(backend.GetKeyValueRevision(key, 1));
    }

    [Fact]
    public void PruneThatStopsOnItsDeleteBudget_LeavesNoHoleBelowTheFloorItRecords()
    {
        const string key = "doc/a";

        // Six revisions replaced long before the cutoff, then a head inside the window.
        for (long revision = 0; revision <= 5; revision++)
            Assert.True(backend.StoreKeyValues([Value(key, revision, MinutesAgo(300 - revision * 10))]));
        Assert.True(backend.StoreKeyValues([Value(key, 6, MinutesAgo(5))]));

        // The budget stops the pass after two of the five deletable rows: the two oldest.
        RevisionPruneResult partial = Prune([key], Age, batchSize: 2);
        Assert.Equal(2, partial.RevisionsDeleted);
        Assert.True(partial.BatchLimitReached);
        Assert.Null(backend.GetKeyValueRevision(key, 0));
        Assert.Null(backend.GetKeyValueRevision(key, 1));
        Assert.NotNull(backend.GetKeyValueRevision(key, 2));

        // The floor names the oldest survivor, so every read it admits finds the revision it sees.
        HLCTimestamp floor = backend.GetPrunedHistoryFloor();
        Assert.Equal(At(MinutesAgo(280)).L / 1000, floor.L / 1000);

        // Between revisions 4 and 5: revision 4, which a newest-first delete would have removed.
        AssertReadSees(key, MinutesAgo(255), expectedRevision: 4);

        // The next pass takes the rest of the deletable rows, and the boundary revision stays.
        RevisionPruneResult rest = Prune([key], Age);
        Assert.Equal(3, rest.RevisionsDeleted);
        Assert.False(rest.BatchLimitReached);
        AssertReadSees(key, MinutesAgo(61), expectedRevision: 5);
    }
}
