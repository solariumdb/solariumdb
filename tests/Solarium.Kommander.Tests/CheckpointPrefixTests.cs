using Kommander.Data;
using Kommander.Time;
using Solarium.Tests;
using static Solarium.Kommander.Tests.Logs;

namespace Solarium.Kommander.Tests;

/// <summary>
/// How far a committed checkpoint raises the last checkpoint of <see cref="SolariumWAL"/>: to the highest
/// checkpoint row whose whole prefix is present and resolved. The commit frontier proves the rows that its
/// advances read, and the checkpoint rows among them, so a checkpoint does not read its interval of the log
/// again. The frontier must never stand in for an id that has no row or whose row is not resolved, whatever a
/// truncation, a boundary, a compaction, a rewrite of a row, a failed write or a reopen did before.
/// </summary>
public sealed class CheckpointPrefixTests : IDisposable
{
    private const int Partition = 1;
    private const int ShardNeighbor = Partition + 8;   // the same shard

    private readonly TempDirectory _directory = new();

    /// <summary>Deletes the test's directory.</summary>
    public void Dispose() => _directory.Dispose();

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_checkpoint_does_not_read_the_committed_rows_of_its_prefix(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);

        ProposeAndCommit(wal, 1, 5_000);
        wal.FlushMemTablesForTesting(wait: true);
        Write(wal, Checkpoint(5_001));
        Assert.Equal(5_001, wal.GetLastCheckpoint(Partition));

        // The checkpoint's own id: the frontier ends below it.
        Assert.Equal(1, wal.CheckpointIdsLookedUp);

        // The next interval, with the checkpoint in one batch with its last rows, which the frontier does not hold yet.
        ProposeAndCommit(wal, 5_002, 10_000);
        wal.FlushMemTablesForTesting(wait: true);
        Write(wal, Proposed(10_001), Proposed(10_002), Committed(10_001), Committed(10_002), Checkpoint(10_003));
        Assert.Equal(10_003, wal.GetLastCheckpoint(Partition));
        Assert.Equal(1 + 3, wal.CheckpointIdsLookedUp);
    }

    // The frontier that an open finds says nothing about how it got there, so the first checkpoint looks up the
    // rows between the last checkpoint and that frontier, and no row that was committed since.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void After_a_reopen_only_the_first_checkpoint_reads_the_rows_committed_before_it(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using (SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path))
        {
            ProposeAndCommit(wal, 1, 1_000);
            Write(wal, Checkpoint(1_001));
            ProposeAndCommit(wal, 1_002, 2_000);
        }

        using SolariumWAL reopened = Wals.Open(scope.Environment, _directory.Path);
        ProposeAndCommit(reopened, 2_001, 3_000);
        Write(reopened, Checkpoint(3_001));
        Assert.Equal(3_001, reopened.GetLastCheckpoint(Partition));
        Assert.Equal(999 + 1, reopened.CheckpointIdsLookedUp);

        ProposeAndCommit(reopened, 3_002, 4_000);
        Write(reopened, Checkpoint(4_001));
        Assert.Equal(4_001, reopened.GetLastCheckpoint(Partition));
        Assert.Equal(999 + 1 + 1, reopened.CheckpointIdsLookedUp);
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_gap_above_the_commit_frontier_holds_the_last_checkpoint_back(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        CapturingLogger logger = new();
        using SolariumWAL wal = new(_directory.Path, "wal", logger, syncWrites: false, new SolariumWalOptions { Environment = scope.Environment });

        // Backfilled rows, Committed: a Proposed row above the frontier would hold the checkpoint back too.
        ProposeAndCommit(wal, 1, 100);
        Write(wal, [.. Range(102, 109, 1, RaftLogType.Committed)]);
        Write(wal, Checkpoint(110));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
        Assert.Contains(logger.Warnings, warning => warning.Contains("checkpoint 110: entry 101 is missing. It is now -1", StringComparison.Ordinal));

        ProposeAndCommit(wal, 101, 101);
        Write(wal, Checkpoint(111));
        Assert.Equal(111, wal.GetLastCheckpoint(Partition));
    }

    // The boundary at 100 certifies 61 to 99, which have no row, and the frontier passes them on its word. The
    // truncation takes the boundary away and leaves the frontier at the cut, above ids that nothing certifies.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_frontier_clamped_by_a_truncation_does_not_certify_the_ids_it_passed_without_a_row(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);
        LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: true);
        Assert.Equal(40, wal.GetLastCheckpoint(Partition));

        // A checkpoint right above the frontier, then one after more commits moved the frontier.
        Write(wal, Checkpoint(81));
        Assert.Equal(40, wal.GetLastCheckpoint(Partition));
        ProposeAndCommit(wal, 82, 90);
        Write(wal, Checkpoint(91));
        Assert.Equal(40, wal.GetLastCheckpoint(Partition));

        // A backfill of the hole lets the next checkpoint rise. Rows at or below the frontier are written as Proposed.
        Write(wal, [.. Range(61, 80, 1, RaftLogType.Proposed)]);
        Write(wal, Checkpoint(92));
        Assert.Equal(92, wal.GetLastCheckpoint(Partition));
    }

    // With no checkpoint left, the prefix is unknown, and a lookup from id 1 must decide.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_truncation_of_the_only_checkpoint_leaves_the_frontier_no_word_on_the_prefix(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);
        LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: false);
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));

        ProposeAndCommit(wal, 81, 90);
        Write(wal, Checkpoint(91));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
    }

    // The rows of the truncation are deleted, and then its sync ledger write fails once. The WAL goes on without a
    // reopen, and the second try finds no row to delete and no checkpoint to lower.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_truncation_that_landed_but_failed_leaves_the_frontier_no_word_on_the_prefix(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = new(scope.Environment);
        using SolariumWAL wal = Wals.Open(hooks, _directory.Path, syncWrites: true);
        LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: true, beforeTheTruncation: () =>
        {
            int ledgerFlushes = 0;
            hooks.FailingPaths = path => path.EndsWith(".kommander-sync-ledger", StringComparison.Ordinal) && Interlocked.Increment(ref ledgerFlushes) == 1;
            hooks.FailFlushes = true;
        });
        hooks.FailFlushes = false;
        Assert.NotNull(wal.LastStorageFailureMessage);
        Assert.Equal(0, wal.EngineReopenCount);
        Assert.Equal(40, wal.GetLastCheckpoint(Partition));

        ProposeAndCommit(wal, 81, 90);
        Write(wal, Checkpoint(91));
        Assert.Equal(40, wal.GetLastCheckpoint(Partition));
    }

    // A database can already hold a frontier above a hole when it is opened.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_persisted_frontier_above_a_hole_does_not_certify_it_after_a_reopen(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using (SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path))
            LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: true);

        using SolariumWAL reopened = Wals.Open(scope.Environment, _directory.Path);
        ProposeAndCommit(reopened, 81, 90);
        Write(reopened, Checkpoint(91));
        Assert.Equal(40, reopened.GetLastCheckpoint(Partition));
    }

    // Compaction deletes 1 to 99 below the checkpoint at 100, and the floor hides them. The truncation and the
    // boundary then lower the floor to 30, so nothing but the missing rows says that 31 to 50 are gone.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_frontier_above_compacted_ids_does_not_certify_them_once_the_floor_is_lowered(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);

        // A second partition in the shard makes the compaction delete every row below the floor.
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(ShardNeighbor, [Committed(1)])]));
        ProposeAndCommit(wal, 1, 99);
        Write(wal, Checkpoint(100));
        ProposeAndCommit(wal, 101, 150);
        Assert.Equal(RaftOperationStatus.Success, wal.CompactLogsOlderThan(Partition, 100, 1_000).Status);

        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(Partition, 50));
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(Partition, 30, 1, sync: false));
        Assert.Equal(30, wal.GetCompactionFloorForTesting(Partition));
        Assert.Equal([30L], Ids(wal.ReadLogsRange(Partition, 1)));

        ProposeAndCommit(wal, 51, 60);
        Write(wal, Checkpoint(61));
        Assert.Equal(30, wal.GetLastCheckpoint(Partition));
    }

    // A compaction pass takes its bound from the caller, which can have read a checkpoint that a truncation then
    // removed, so it can delete rows above the recorded one. The floor hides them until a boundary lowers it.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_boundary_that_lowers_the_floor_does_not_leave_the_frontier_to_certify_the_compacted_ids(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);

        // A second partition in the shard makes the compaction delete every row below the floor.
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(ShardNeighbor, [Committed(1)])]));
        ProposeAndCommit(wal, 1, 100);
        Assert.Equal(RaftOperationStatus.Success, wal.CompactLogsOlderThan(Partition, 101, 1_000).Status);
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(Partition, 50, 1, sync: false));
        Assert.Equal(50, wal.GetCompactionFloorForTesting(Partition));
        Assert.Equal([50L], Ids(wal.ReadLogsRange(Partition, 1)));

        ProposeAndCommit(wal, 101, 110);
        Write(wal, Checkpoint(111));
        Assert.Equal(50, wal.GetLastCheckpoint(Partition));
    }

    // The frontier passes the checkpoint row at 1002 on its way to the marker of 1003, so the next checkpoint
    // certifies it without a read, and reads only the Proposed row that stops it: one checkpoint behind.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_checkpoint_row_that_the_frontier_passed_is_certified_without_a_read(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        CapturingLogger logger = new();
        using SolariumWAL wal = new(_directory.Path, "wal", logger, syncWrites: false, new SolariumWalOptions { Environment = scope.Environment });

        ProposeAndCommit(wal, 1, 1_000);
        Write(wal, Proposed(1_001));
        Write(wal, Checkpoint(1_002));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
        Assert.Equal(1, wal.CheckpointIdsLookedUp);
        Assert.Contains(logger.Warnings, warning => warning.Contains("checkpoint 1002: entry 1001 is not resolved. It is now -1", StringComparison.Ordinal));

        Write(wal, Committed(1_001));
        Write(wal, Proposed(1_003));
        Write(wal, Committed(1_003));
        Write(wal, Proposed(1_004));
        Write(wal, Checkpoint(1_005));
        Assert.Equal(1_002, wal.GetLastCheckpoint(Partition));
        Assert.Equal(1 + 1, wal.CheckpointIdsLookedUp);
        Assert.Contains(logger.Warnings, warning => warning.Contains("checkpoint 1005: entry 1004 is not resolved. It is now 1002", StringComparison.Ordinal));
    }

    // A ProposedCheckpoint row reads as unresolved at any id, so one that lands below the frontier ends what the
    // frontier proves, and the next checkpoint reads its prefix.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_proposed_checkpoint_that_lands_below_the_frontier_holds_the_next_checkpoint_back(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);

        ProposeAndCommit(wal, 1, 100);
        Write(wal, Row(50, RaftLogType.ProposedCheckpoint));
        Write(wal, Checkpoint(101));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
        Assert.Equal(50, wal.CheckpointIdsLookedUp);

        // Its commit resolves it, and the checkpoint it commits certifies the prefix below it.
        Write(wal, Checkpoint(50));
        Assert.Equal(50, wal.GetLastCheckpoint(Partition));
        Write(wal, Checkpoint(102));
        Assert.Equal(102, wal.GetLastCheckpoint(Partition));
    }

    // The frontier proved the checkpoint row at 11. A row that replaces it, here a Proposed row that reads as
    // Committed below the frontier, leaves no checkpoint row at 11 for the next checkpoint to certify.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_row_that_replaces_the_proven_checkpoint_row_is_not_certified_as_a_checkpoint(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);
        LeaveACheckpointRowBelowTheFrontier(wal);

        Write(wal, Proposed(11));
        Assert.Equal(RaftLogType.Committed, Assert.Single(wal.ReadLogsRange(Partition, 11, 1)).Type);
        Write(wal, Proposed(13));
        Write(wal, Checkpoint(14));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
    }

    // The same replacement, staged in the batch of the checkpoint: the check sees it before the batch lands.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_checkpoint_batch_that_replaces_the_proven_checkpoint_row_does_not_certify_it(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);
        LeaveACheckpointRowBelowTheFrontier(wal);

        Write(wal, Row(11, RaftLogType.RolledBack), Proposed(13), Checkpoint(14));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_proposed_checkpoint_staged_below_the_frontier_in_the_batch_of_the_checkpoint_holds_it_back(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);

        ProposeAndCommit(wal, 1, 12);
        Write(wal, Row(5, RaftLogType.ProposedCheckpoint), Checkpoint(13));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
    }

    // The write of the ProposedCheckpoint row lands, and then the sync ledger fails. The recovery's canary write
    // passes, so the WAL retries without a reopen, and the ledger fails again after the retry landed the row too.
    // The write reports a failure, and the WAL never learns what it put below the frontier.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_write_that_landed_but_failed_leaves_the_frontier_no_word_on_its_rows(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = new(scope.Environment);
        using SolariumWAL wal = Wals.Open(hooks, _directory.Path, syncWrites: true);
        ProposeAndCommit(wal, 1, 100);

        int ledgerFlushes = 0;
        hooks.FailingPaths = path => path.EndsWith(".kommander-sync-ledger", StringComparison.Ordinal) && Interlocked.Increment(ref ledgerFlushes) is 1 or 3;
        hooks.FailFlushes = true;
        Assert.Equal(RaftOperationStatus.Errored, wal.Write([(Partition, [Row(50, RaftLogType.ProposedCheckpoint)])]));
        hooks.FailFlushes = false;
        Assert.Equal(0, wal.EngineReopenCount);
        Assert.Equal(RaftLogType.ProposedCheckpoint, Assert.Single(wal.ReadLogsRange(Partition, 50, 1)).Type);

        Write(wal, Checkpoint(101));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
    }

    // The reopen leaves the ProposedCheckpoint row at 5 below the frontier where the proof starts, so the batch's
    // check stops there, while the checkpoint row that the batch writes at 25, below the frontier, becomes the
    // highest one the frontier proves. Once row 5 resolves, the next checkpoint certifies 25 and reads only the
    // rows below the proof's start and the one above the frontier.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_checkpoint_row_that_a_batch_writes_below_the_frontier_is_certified_without_a_read(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using (SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path))
        {
            ProposeAndCommit(wal, 1, 20);
            Write(wal, Row(5, RaftLogType.ProposedCheckpoint));
        }

        using SolariumWAL reopened = Wals.Open(scope.Environment, _directory.Path);
        ProposeAndCommit(reopened, 21, 30);
        Write(reopened, Checkpoint(25), Proposed(31));
        Assert.Equal(-1, reopened.GetLastCheckpoint(Partition));
        Assert.Equal(5, reopened.CheckpointIdsLookedUp);

        Write(reopened, Checkpoint(5));
        Assert.Equal(5, reopened.GetLastCheckpoint(Partition));
        Assert.Equal(5 + 5, reopened.CheckpointIdsLookedUp);

        Write(reopened, Checkpoint(32));
        Assert.Equal(25, reopened.GetLastCheckpoint(Partition));
        Assert.Equal(5 + 5 + 15 + 1, reopened.CheckpointIdsLookedUp);
    }

    // The boundary at 10 certifies 3 to 5, which have no row, and the marker of 6 passes them on its word. The
    // repair then finds the unresolved row at 8 below the leader's checkpoint row at 10 and lowers the last
    // checkpoint to -1, so nothing certifies 3 to 5 any more.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_repair_that_lowers_the_last_checkpoint_leaves_the_frontier_no_word_on_the_ids_it_passed(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using SolariumWAL wal = Wals.Open(scope.Environment, _directory.Path);

        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(Partition, 10, 1, sync: false));
        Write(wal, Committed(1));
        Write(wal, Committed(2));
        Write(wal, Proposed(6));
        Write(wal, Committed(6));
        Assert.Equal(RaftLogType.Committed, Assert.Single(wal.ReadLogsRange(Partition, 6, 1)).Type);
        Write(wal, Proposed(8));
        Write(wal, CheckpointOfALeader(10));
        Assert.Equal(10, wal.GetLastCheckpoint(Partition));

        Assert.Equal(-1, wal.RepairLastCheckpoint(Partition, -1));

        Write(wal, Committed(7));
        Write(wal, Committed(8));
        Assert.Equal(RaftLogType.Committed, Assert.Single(wal.ReadLogsRange(Partition, 8, 1)).Type);
        Write(wal, CheckpointOfALeader(9));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));
    }

    // Every way a row, the frontier, the checkpoint, the floor and the certificate can move, in random order.
    // After each write the test reads the log and decides from its rows alone how far the last checkpoint must
    // rise: to the highest checkpoint row before the first id above the last checkpoint that has no row, or whose
    // row is not resolved and not certified.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void The_last_checkpoint_rises_to_the_highest_checkpoint_row_with_a_present_and_resolved_prefix(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        int[] outcomes = new int[4];
        for (int seed = 0; seed < 24; seed++)
        {
            Random random = new(seed);
            string path = _directory.Combine($"random-{seed}");
            SolariumWAL wal = Wals.Open(scope.Environment, path);

            // The certificate is in memory only, so the test keeps its own copy, clamped as the WAL clamps it.
            long certified = -1;
            try
            {
                if (seed % 2 == 0)
                    Assert.Equal(RaftOperationStatus.Success, wal.Write([(ShardNeighbor, [Committed(1)])]));

                for (int step = 0; step < 250; step++)
                {
                    string context = $"seed {seed}, step {step}";
                    long max = Math.Max(wal.GetMaxLog(Partition), 0);
                    int action = random.Next(100);
                    if (action < 30 || action >= 99)
                        ProposeAndCommit(wal, max + 1 + (random.Next(12) == 0 ? random.Next(1, 4) : 0), max + random.Next(1, 8));
                    else if (action < 36)
                        outcomes[(int)WriteAndCheck(wal, Range(max + 1, max + random.Next(1, 4), 1, RaftLogType.Proposed), certified, random, context)]++;
                    else if (action < 42)
                        FillAGap(wal, random, certified, context);
                    else if (action < 47)
                        CommitSomeProposedRows(wal, random, certified, withCheckpoint: false, context);
                    else if (action < 52)
                        RewriteARow(wal, random, certified, context);
                    else if (action < 64)
                        outcomes[(int)CheckpointAboveTheLog(wal, random, certified, context)]++;
                    else if (action < 68)
                        outcomes[(int)CommitSomeProposedRows(wal, random, certified, withCheckpoint: true, context)]++;
                    else if (action < 71)
                    {
                        long through = random.NextInt64(Math.Max(0, wal.GetLastCheckpoint(Partition)), max + 1);
                        wal.CertifyResolvedThrough(Partition, through);
                        certified = Math.Max(certified, through);
                    }
                    else if (action < 76)
                    {
                        long cut = random.NextInt64(Math.Max(0, max - 40), max + 1);
                        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(Partition, cut));
                        certified = Math.Min(certified, cut);
                    }
                    else if (action < 79)
                        Assert.Equal(RaftOperationStatus.Success, wal.TruncateProposedLogsAfter(Partition, random.NextInt64(Math.Max(0, max - 10), max + 1)));
                    else if (action < 84)
                    {
                        long index = random.NextInt64(Math.Max(1, max - 30), max + 20);
                        (RaftOperationStatus status, bool suffixTruncated) = wal.InstallSnapshotBoundary(Partition, index, 1, sync: false);
                        Assert.Equal(RaftOperationStatus.Success, status);
                        if (suffixTruncated)
                            certified = Math.Min(certified, index);
                    }
                    else if (action < 91)
                        Assert.Equal(RaftOperationStatus.Success, wal.CompactLogsOlderThan(Partition, wal.GetLastCheckpoint(Partition), 1_000).Status);
                    else if (action < 95)
                        wal.FlushMemTablesForTesting(wait: true);
                    else if (action < 97)
                    {
                        wal.Dispose();
                        wal = Wals.Open(scope.Environment, path);
                        certified = -1;
                    }
                    else
                        Assert.Equal(RaftOperationStatus.Success, wal.Write([(ShardNeighbor, [Committed(Math.Max(wal.GetMaxLog(ShardNeighbor), 0) + 1)])]));
                }
            }
            finally
            {
                wal.Dispose();
            }
        }

        // Each outcome must be common, or the comparison shows little.
        string counts = $"{outcomes[(int)Outcome.RoseToTheCheckpoint]} checkpoints rose to their own id, {outcomes[(int)Outcome.RoseBehind]} to an earlier checkpoint row, and {outcomes[(int)Outcome.Withheld]} were withheld";
        Assert.True(outcomes[(int)Outcome.RoseToTheCheckpoint] > 200, counts);
        Assert.True(outcomes[(int)Outcome.RoseBehind] > 40, counts);
        Assert.True(outcomes[(int)Outcome.Withheld] > 200, counts);
    }

    // What one checked write did to the last checkpoint.
    private enum Outcome
    {
        NoCheckpoint,
        RoseToTheCheckpoint,
        RoseBehind,
        Withheld,
    }

    // Writes rows, and checks the last checkpoint against the rows readable after the write: the read shows each
    // row with the type it has once the batch landed, which is the type the check of the checkpoint must use.
    // Sometimes the batch also carries a row of the other partition in the shard.
    private static Outcome WriteAndCheck(SolariumWAL wal, List<RaftLog> rows, long certified, Random random, string context)
    {
        long last = wal.GetLastCheckpoint(Partition);
        long floor = wal.GetCompactionFloorForTesting(Partition);
        long checkpointId = -1;
        foreach (RaftLog row in rows)
            if (row.Type == RaftLogType.CommittedCheckpoint)
                checkpointId = Math.Max(checkpointId, row.Id);

        List<(int, List<RaftLog>)> batch = [(Partition, rows)];
        if (random.Next(4) == 0)
            batch.Add((ShardNeighbor, [Committed(Math.Max(wal.GetMaxLog(ShardNeighbor), 0) + 1)]));

        Assert.Equal(RaftOperationStatus.Success, wal.Write(batch));

        Dictionary<long, RaftLogType> types = wal.ReadLogsRange(Partition, 1).ToDictionary(row => row.Id, row => row.Type);
        long first = Math.Max(last, 0) + 1;
        long expected = last;
        long stop = -1;
        if (checkpointId > last && first >= floor)
            for (long id = first; id <= checkpointId; id++)
            {
                if (!types.TryGetValue(id, out RaftLogType type) || (type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint && id > certified))
                {
                    stop = id;
                    break;
                }

                if (type == RaftLogType.CommittedCheckpoint)
                    expected = id;
            }

        long actual = wal.GetLastCheckpoint(Partition);
        Assert.True(
            actual == expected,
            $"{context}: a checkpoint at {checkpointId} over {last} (floor {floor}, certified through {certified}, stopped at {stop}) left {actual}, not {expected}");

        if (checkpointId <= last)
            return Outcome.NoCheckpoint;

        return actual == checkpointId ? Outcome.RoseToTheCheckpoint : actual > last ? Outcome.RoseBehind : Outcome.Withheld;
    }

    // A checkpoint above the log, alone or in one batch with the rows before it, some of them left Proposed.
    private static Outcome CheckpointAboveTheLog(SolariumWAL wal, Random random, long certified, string context)
    {
        long id = Math.Max(wal.GetMaxLog(Partition), 0) + 1 + (random.Next(10) == 0 ? 1 : 0);
        List<RaftLog> batch = [];
        for (int rows = random.Next(3); rows > 0; rows--)
        {
            batch.Add(Proposed(id));
            if (random.Next(3) > 0)
                batch.Add(Committed(id));

            id++;
        }

        batch.Add(Checkpoint(id));
        return WriteAndCheck(wal, batch, certified, random, context);
    }

    // The commit markers of some rows that read as Proposed, as a leader sends them once a quorum holds the rows,
    // and with a checkpoint above the log in the same batch when asked.
    private static Outcome CommitSomeProposedRows(SolariumWAL wal, Random random, long certified, bool withCheckpoint, string context)
    {
        List<RaftLog> batch = [];
        foreach (RaftLog row in wal.ReadLogsRange(Partition, 1))
            if (row.Type == RaftLogType.Proposed && random.Next(2) == 0)
                batch.Add(Committed(row.Id));

        if (withCheckpoint)
            batch.Add(Checkpoint(Math.Max(wal.GetMaxLog(Partition), 0) + 1));

        return batch.Count == 0 ? Outcome.NoCheckpoint : WriteAndCheck(wal, batch, certified, random, context);
    }

    // A row written again over one the log holds, or into a gap, with any type: a checkpoint row below the log, a
    // rolled-back row, a Proposed row over a committed one. Near the last checkpoint, and sometimes below it.
    private static void RewriteARow(SolariumWAL wal, Random random, long certified, string context)
    {
        long max = wal.GetMaxLog(Partition);
        long low = Math.Max(1, wal.GetLastCheckpoint(Partition) - 3);
        if (max < low)
            return;

        RaftLogType[] types =
        [
            RaftLogType.Proposed, RaftLogType.Committed, RaftLogType.ProposedCheckpoint, RaftLogType.CommittedCheckpoint,
            RaftLogType.RolledBack, RaftLogType.RolledBackCheckpoint,
        ];

        WriteAndCheck(wal, [Row(random.NextInt64(low, max + 1), types[random.Next(types.Length)])], certified, random, context);
    }

    // A backfill as a leader ships it: Committed or Proposed rows at the lowest ids without a row above the last
    // checkpoint.
    private static void FillAGap(SolariumWAL wal, Random random, long certified, string context)
    {
        HashSet<long> present = [.. Ids(wal.ReadLogsRange(Partition, 1))];
        long max = wal.GetMaxLog(Partition);
        List<RaftLog> rows = [];
        for (long id = Math.Max(wal.GetLastCheckpoint(Partition), 0) + 1; id <= max && rows.Count < 20; id++)
            if (!present.Contains(id))
                rows.Add(random.Next(2) == 0 ? Committed(id) : Proposed(id));

        if (rows.Count > 0)
            WriteAndCheck(wal, rows, certified, random, context);
    }

    // Leaves rows 1 to 12 resolved, the checkpoint row at 11 above a last checkpoint of -1, and the frontier at 12
    // after it passed row 11 on its way to the marker of 12.
    private static void LeaveACheckpointRowBelowTheFrontier(SolariumWAL wal)
    {
        ProposeAndCommit(wal, 1, 9);
        Write(wal, Proposed(10));
        Write(wal, Checkpoint(11));
        Assert.Equal(-1, wal.GetLastCheckpoint(Partition));

        Write(wal, Committed(10));
        Write(wal, Proposed(12));
        Write(wal, Committed(12));
    }

    private static RaftLog Row(long id, RaftLogType type) => new() { Id = id, Term = 1, Type = type, LogType = "op" };

    // A checkpoint row as a leader proposes it, with a timestamp: the repair tells an installed boundary, which has
    // none, from it.
    private static RaftLog CheckpointOfALeader(long id) =>
        new() { Id = id, Term = 1, Type = RaftLogType.CommittedCheckpoint, Time = new HLCTimestamp(1, 1_000 + id, 0), LogType = "chk" };

    // Leaves rows 1 to 60 and the commit frontier at 80, with no row at 61 to 80.
    private static void LeaveTheFrontierAboveAHole(SolariumWAL wal, bool checkpointBelowTheHole, Action? beforeTheTruncation = null)
    {
        ProposeAndCommit(wal, 1, 39);
        if (checkpointBelowTheHole)
            Write(wal, Checkpoint(40));
        else
            ProposeAndCommit(wal, 40, 40);

        ProposeAndCommit(wal, 41, 60);
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(Partition, 100, 1, sync: false));
        ProposeAndCommit(wal, 101, 110);
        beforeTheTruncation?.Invoke();
        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(Partition, 80));
        Assert.Equal(60, wal.GetMaxLog(Partition));
    }

    // Rows first to last as a leader writes them: Proposed, then their commit markers, in batches of 500.
    private static void ProposeAndCommit(SolariumWAL wal, long first, long last)
    {
        for (long from = first; from <= last; from += 500)
        {
            long to = Math.Min(last, from + 499);
            Write(wal, [.. Range(from, to, 1, RaftLogType.Proposed)]);
            Write(wal, [.. Range(from, to, 1, RaftLogType.Committed)]);
        }
    }

    private static void Write(SolariumWAL wal, params RaftLog[] logs) =>
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [.. logs])]));
}
