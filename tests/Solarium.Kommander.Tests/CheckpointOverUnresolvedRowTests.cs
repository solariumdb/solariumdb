using System.Collections.Concurrent;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging.Abstractions;
using Solarium.IoUring;
using Solarium.Tests;

namespace Solarium.Kommander.Tests;

/// <summary>
/// The last checkpoint of <see cref="SolariumWAL"/> certifies its whole prefix as committed or compacted, so it
/// must not rise over a row whose commit the node never learned. A follower that lost the commit marker of row 4
/// and then stored the checkpoint at 5 used to record 5, and its next restart skipped row 4 for good. Three rules
/// close it: a checkpoint rises only to the highest checkpoint row with a resolved prefix, a restore lowers one
/// that an earlier release raised wrongly, and an installed snapshot boundary leaves no unresolved row below it.
/// Ported from Kommander's <c>TestCheckpointOverUnresolvedRow</c> at commit 1ebe7d0, unchanged at 9fb2d7c, on
/// every storage environment in place of Kommander's three stores.
/// </summary>
public sealed class CheckpointOverUnresolvedRowTests : IDisposable
{
    private const int P = 3;

    private readonly TempDirectory _directory = new();

    /// <summary>Deletes the test's directory.</summary>
    public void Dispose() => _directory.Dispose();

    /// <summary>
    /// Every storage environment, with the first row the seeded store holds and the durable floor the application
    /// reports to the restore (null for none).
    /// </summary>
    public static TheoryData<string, long, long?> RestoreCases()
    {
        TheoryData<string, long, long?> cases = new();
        foreach (string environment in IoUringStorageEnvironment.IsSupported() ? new[] { "default", "io_uring" } : ["default"])
        {
            cases.Add(environment, 1, null);
            cases.Add(environment, 3, null);
            cases.Add(environment, 1, 2L);
        }

        return cases;
    }

    // ── The write rule ────────────────────────────────────────────────────

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_checkpoint_over_a_proposed_row_is_withheld_until_the_row_resolves(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3));
        Write(wal, Proposed(4));
        Write(wal, Checkpoint(5));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        // The row itself landed: only the certificate waits.
        Assert.Equal(RaftLogType.CommittedCheckpoint, Assert.Single(wal.ReadLogsRange(P, 5, 1)).Type);

        Write(wal, Log(4));
        Write(wal, Checkpoint(6));
        Assert.Equal(6, wal.GetLastCheckpoint(P));
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_checkpoint_over_an_unresolved_checkpoint_is_withheld(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Log(2, RaftLogType.ProposedCheckpoint));
        Write(wal, Checkpoint(3));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_checkpoint_over_rolled_back_rows_advances(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Proposed(2), Log(3, RaftLogType.ProposedCheckpoint));
        Write(wal, Log(2, RaftLogType.RolledBack), Log(3, RaftLogType.RolledBackCheckpoint));
        Write(wal, Checkpoint(4));
        Assert.Equal(4, wal.GetLastCheckpoint(P));
    });

    // The batch that resolves the last row can carry the checkpoint too. Such a marker stages no row at all: the
    // commit frontier of the same batch carries it.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_row_that_resolves_in_the_batch_of_the_checkpoint_counts(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Proposed(2), Proposed(3), Proposed(4));
        Write(wal, Log(2), Log(3), Log(4), Checkpoint(5));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_proposed_row_inside_the_batch_of_the_checkpoint_holds_it_back(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Log(2), Proposed(3), Checkpoint(4));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    // An application that commits in two phases has a prepared row in flight below almost every checkpoint. Each
    // checkpoint then certifies the one before it, so compaction still follows.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task With_a_row_always_in_flight_the_checkpoint_follows_one_behind(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Proposed(2));
        Write(wal, Checkpoint(3));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, Log(2), Proposed(4));
        Write(wal, Checkpoint(5));
        Assert.Equal(3, wal.GetLastCheckpoint(P));

        Write(wal, Log(4), Proposed(6));
        Write(wal, Checkpoint(7));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    // ── The certificate of the Raft layer ─────────────────────────────────

    // Entries through the application's durable floor are committed whatever their rows say, and the leader never
    // sends them again. Without the certificate, one lost marker there would stop the last checkpoint, and
    // compaction with it, for as long as the store lives.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_certified_row_does_not_hold_the_checkpoint_back(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3), Proposed(4));
        wal.CertifyResolvedThrough(P, 4);
        Write(wal, Checkpoint(5));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_certificate_does_not_stand_in_for_an_absent_row(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3));
        wal.CertifyResolvedThrough(P, 4);
        Write(wal, Checkpoint(5));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    // A row written after a truncation is a new row, and the certificate was about the old one.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_truncation_ends_the_certificate_at_the_cut(string environment) => Run(environment, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3), Proposed(4));
        wal.CertifyResolvedThrough(P, 4);
        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfterAndGetMax(P, 3).Status);

        Write(wal, Proposed(4, term: 2));
        Write(wal, Log(5, RaftLogType.CommittedCheckpoint, term: 2));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    // ── The repair ────────────────────────────────────────────────────────

    // The store returns to the last checkpoint it would hold if it had never been raised wrongly.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task The_repair_lowers_a_checkpoint_that_covers_an_unresolved_row(string environment) => RunAsync(environment, (wal, reopen) =>
    {
        SeedWronglyRaisedCheckpoint(wal);

        // No checkpoint row and no compacted prefix below row 4: nothing is certified.
        Assert.Equal(-1, wal.RepairLastCheckpoint(P, -1));

        wal = reopen();
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        // The marker arrives, and the next checkpoint certifies the prefix.
        Write(wal, Log(4));
        Write(wal, Checkpoint(6));
        Assert.Equal(6, wal.GetLastCheckpoint(P));
        return Task.CompletedTask;
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task The_repair_lowers_to_the_checkpoint_row_below_the_unresolved_row(string environment) => Run(environment, wal =>
    {
        SeedWronglyRaisedCheckpoint(wal);
        Write(wal, Checkpoint(2));
        Assert.Equal(2, wal.RepairLastCheckpoint(P, -1));
        Assert.Equal(2, wal.GetLastCheckpoint(P));
    });

    // The compacted prefix stays certified: it was compacted under an earlier last checkpoint.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task The_repair_keeps_the_compacted_prefix(string environment) => Run(environment, wal =>
    {
        SeedWronglyRaisedCheckpoint(wal, firstRow: 3);
        Assert.Equal(2, wal.RepairLastCheckpoint(P, -1));
        Assert.Equal(2, wal.GetLastCheckpoint(P));
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task The_repair_leaves_a_checkpoint_alone_when_the_application_holds_the_row(string environment) => Run(environment, wal =>
    {
        SeedWronglyRaisedCheckpoint(wal);
        Assert.Equal(5, wal.RepairLastCheckpoint(P, 4));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task The_repair_leaves_a_resolved_store_alone(string environment) => Run(environment, wal =>
    {
        Assert.Equal(-1, wal.RepairLastCheckpoint(P, -1));

        Write(wal, Log(1), Proposed(2), Log(3), Checkpoint(4));
        Write(wal, Log(2));
        Write(wal, Checkpoint(5));
        Write(wal, Proposed(6));
        Assert.Equal(5, wal.RepairLastCheckpoint(P, -1));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    // ── The installed boundary ────────────────────────────────────────────

    // A snapshot carries every entry through its boundary, so rows below it that never resolved here go with the
    // install, and the boundary is not mistaken for a checkpoint that was raised wrongly.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task An_installed_boundary_drops_the_unresolved_rows_below_it(string environment) => RunAsync(environment, (wal, reopen) =>
    {
        Write(wal, Log(1), Log(2), Proposed(3), Proposed(4), Log(5, RaftLogType.ProposedCheckpoint));
        Assert.Equal(RaftOperationStatus.Success, wal.InstallSnapshotBoundary(P, 8, 1, sync: true).Status);

        Assert.Equal([1, 2, 8], wal.ReadLogsRange(P, 0).Select(log => log.Id));

        wal = reopen();
        Assert.Equal(8, wal.RepairLastCheckpoint(P, -1));
        return Task.CompletedTask;
    });

    // A store of an earlier release can hold an installed boundary with unresolved rows below it. The snapshot
    // covers them, so that last checkpoint is right. The boundary carries no timestamp, which tells it from a
    // checkpoint that a leader proposed.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task The_repair_trusts_an_installed_boundary(string environment) => Run(environment, wal =>
    {
        Assert.Equal(RaftOperationStatus.Success, wal.InstallSnapshotBoundary(P, 5, 1, sync: true).Status);
        Write(wal, Log(3), Proposed(4));
        Assert.Equal(5, wal.RepairLastCheckpoint(P, -1));

        // An unresolved row above the boundary still counts, and the boundary is then the answer.
        Write(wal, Log(6), Log(7), Checkpoint(8));
        Assert.Equal(8, wal.GetLastCheckpoint(P));
        Write(wal, Proposed(7));
        if (wal.ReadLogsRange(P, 7, 1)[0].Type == RaftLogType.Proposed)
            Assert.Equal(5, wal.RepairLastCheckpoint(P, -1));
    });

    // ── The restore ───────────────────────────────────────────────────────

    // The restart that lost the entry: the commit index must stop below the unresolved row, so that the leader
    // sends it again. Row 4 is present, so presence still covers the whole log and the node keeps its place in an
    // election.
    [Theory]
    [MemberData(nameof(RestoreCases))]
    public Task A_restore_does_not_commit_a_row_under_a_wrongly_raised_checkpoint(string environment, long firstRow, long? floor) =>
        RunAsync(environment, async (wal, reopen) =>
        {
            SeedWronglyRaisedCheckpoint(wal, firstRow);
            wal = reopen();

            (RaftWriteAhead ahead, List<long> delivered, Action close) = await RestoreAsync(wal, floor);
            try
            {
                Assert.Equal(3, ahead.GetCommitIndex());
                Assert.Equal(5, ahead.GetPresentIndex());
                Assert.Contains(3, delivered);
                Assert.DoesNotContain(4, delivered);
            }
            finally
            {
                close();
            }
        });

    // The application already holds row 4, so nothing is lost: the checkpoint stands, and a later one rises over
    // the row although its marker never arrives.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public Task A_restore_trusts_a_row_that_the_application_holds(string environment) => RunAsync(environment, async (wal, reopen) =>
    {
        Write(wal, Log(1), Log(2), Log(3), Proposed(4), Log(5));
        wal = reopen();

        (RaftWriteAhead ahead, _, Action close) = await RestoreAsync(wal, floor: 5);
        try
        {
            Assert.Equal(5, ahead.GetCommitIndex());

            Write(wal, Checkpoint(6));
            Assert.Equal(6, wal.GetLastCheckpoint(P));
        }
        finally
        {
            close();
        }
    });

    // ── Support ───────────────────────────────────────────────────────────

    private static RaftLog Log(long id, RaftLogType type = RaftLogType.Committed, long term = 1) => new()
    {
        Id = id,
        Term = term,
        Type = type,
        Time = new HLCTimestamp(1, 1000 + id, 0),
        LogType = "unresolved-row",
        LogData = [1, 2, 3],
    };

    private static RaftLog Proposed(long id, long term = 1) => Log(id, RaftLogType.Proposed, term);

    private static RaftLog Checkpoint(long id) => Log(id, RaftLogType.CommittedCheckpoint);

    private static void Write(IWAL wal, params RaftLog[] logs) =>
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(P, [.. logs])]));

    // Runs body over a new WAL with synced writes. reopen closes the WAL and opens it again from disk.
    private async Task RunAsync(string environment, Func<IWAL, Func<IWAL>, Task> body)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        IWAL wal = Wals.Open(scope.Environment, _directory.Path, syncWrites: true);
        try
        {
            await body(wal, () =>
            {
                wal.Dispose();
                wal = Wals.Open(scope.Environment, _directory.Path, syncWrites: true);
                return wal;
            });
        }
        finally
        {
            try
            {
                wal.Dispose();
            }
            catch (ObjectDisposedException)
            {
                // A restore test hands the WAL to a manager, whose disposal already closed it.
            }
        }
    }

    private Task Run(string environment, Action<IWAL> body) => RunAsync(environment, (wal, _) =>
    {
        body(wal);
        return Task.CompletedTask;
    });

    // The store an earlier release left: committed rows through 3, row 4 without its commit marker, and a last
    // checkpoint at 5 over it. The boundary call is the only public way to record a last checkpoint without the
    // rule, and the rows then replace the boundary row with one that a leader proposed.
    private static void SeedWronglyRaisedCheckpoint(IWAL wal, long firstRow = 1)
    {
        Assert.Equal(RaftOperationStatus.Success, wal.InstallSnapshotBoundary(P, 5, 1, sync: true).Status);

        for (long id = firstRow; id <= 3; id++)
            Write(wal, Log(id));

        Write(wal, Proposed(4));
        Write(wal, Checkpoint(5));

        Assert.Equal(5, wal.GetLastCheckpoint(P));
        Assert.Equal(RaftLogType.Proposed, Assert.Single(wal.ReadLogsRange(P, 4, 1)).Type);
    }

    // Restores partition P from the WAL as a node start does, with the application's durable floor when one is
    // given. Returns the write-ahead, the ids the restore delivered to the application, and the shutdown.
    private static async Task<(RaftWriteAhead Ahead, List<long> Delivered, Action Close)> RestoreAsync(IWAL wal, long? floor)
    {
        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9001,
            InitialPartitions = 0,
            ApplicationDurabilityProvider = floor is null ? null : new FixedFloor(floor.Value),
        };

        RaftManager manager = new(config, new StaticDiscovery([]), wal, new InMemoryCommunication(), new HybridLogicalClock(), NullLogger<IRaft>.Instance);

        ConcurrentDictionary<long, bool> delivered = new();
        manager.OnLogRestored += (_, log) =>
        {
            delivered[log.Id] = true;
            return Task.FromResult(true);
        };

        ((FairReadScheduler)manager.ReadScheduler).Start();
        ((FairWalScheduler)manager.WalScheduler).Start();

        // The partition restores on its own too, so the delivered ids are read as a set.
        RaftPartition partition = new(manager, wal, P, startRange: 0, endRange: 0, NullLogger<IRaft>.Instance);
        RaftWriteAhead ahead = new(manager, _ => { }, partition, wal);
        await ahead.CompleteRestoreAsync(await ahead.LoadRestoreLogsAsync());

        return (ahead, [.. delivered.Keys.Order()], () =>
        {
            partition.Dispose();
            manager.Dispose();
        });
    }

    /// <summary>An application that reports the same durable floor for every partition.</summary>
    private sealed class FixedFloor(long floor) : IApplicationDurabilityProvider
    {
        /// <inheritdoc/>
        public long GetDurablyAppliedIndex(int partitionId) => floor;
    }
}
