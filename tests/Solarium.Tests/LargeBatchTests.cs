using static Solarium.Tests.Text;

namespace Solarium.Tests;

/// <summary>
/// Batches whose WAL records are above 64 KB, which writers encode in buffers that the database reuses: what they
/// allocate, when a buffer goes back, and that no record is written over while its group still needs it.
/// </summary>
public sealed class LargeBatchTests : IDisposable
{
    private const int Kilobyte = 1024;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private readonly TempDirectory _directory = new();

    private string DbPath => _directory.Combine("db");

    [Theory]
    [MemberData(nameof(Environments.AvailableWithCommits), MemberType = typeof(Environments))]
    public void Large_batches_written_one_after_another_share_one_record_buffer(string environment, bool pipelined)
    {
        const int count = 1000;
        using EnvironmentScope scope = Environments.Create(environment);
        DbOptions options = scope.Options() with
        {
            EnablePipelinedWrite = pipelined,
            DefaultColumnFamilyOptions = new ColumnFamilyOptions { WriteBufferSize = 8 * 1024 * Kilobyte },
        };
        using SolariumDb db = SolariumDb.Open(DbPath, options);

        // The second one is a little above the cap of a write group, as the batches of a caller that cuts them there.
        WriteBatch[] batches = [Batch(10, 70 * Kilobyte, 1), Batch(15, 70 * Kilobyte, 2), Batch(9, 70 * Kilobyte, 3)];
        foreach (WriteBatch batch in batches)
            db.Write(batch);

        long allocated = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < count; i++)
            db.Write(batches[i % 10 == 0 ? 1 : i % 2 * 2]);
        allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;

        // The records are about 690 MB. What is left is a few hundred bytes a write for the writer and its group,
        // and a few KB for each memtable switch.
        Assert.InRange(allocated, 0, 2 * 1024 * Kilobyte);
        Assert.Single(db.RecordBuffers.Kept());
    }

    [Theory]
    [InlineData(1L << 20, 2000 * Kilobyte, true)]
    [InlineData(1L << 20, 2048 * Kilobyte, false)]   // with its key and headers, the record is above twice the cap
    [InlineData(256L * Kilobyte, 700 * Kilobyte, false)]
    [InlineData(long.MaxValue, 3000 * Kilobyte, true)]
    public void A_database_keeps_record_buffers_of_up_to_twice_the_group_cap(long groupCap, int valueLength, bool kept)
    {
        using SolariumDb db = SolariumDb.Open(DbPath, new DbOptions { MaxWriteBatchGroupSizeBytes = groupCap });

        db.Put(B("key"), new byte[valueLength]);

        Assert.Equal(kept ? 1 : 0, db.RecordBuffers.Kept().Length);
        Assert.Equal(valueLength, db.Get(B("key"))!.Length);
    }

    [Theory]
    [MemberData(nameof(Environments.AvailableWithCommits), MemberType = typeof(Environments))]
    public async Task A_record_buffer_goes_to_another_writer_only_after_the_append_of_its_record(string environment, bool pipelined)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        HookedEnvironment hooks = new(scope.Environment) { GatedPaths = IsLog };
        DbOptions options = scope.Options() with { Environment = hooks, EnablePipelinedWrite = pipelined };

        using (SolariumDb db = SolariumDb.Open(DbPath, options))
        {
            using HookedEnvironment.GateRelease release = hooks.OpenGatesAtEnd();
            db.Put(B("warm"), Value(200 * Kilobyte, 1));
            byte[] first = Assert.Single(db.RecordBuffers.Kept());

            // The append of a record alone in its group is held before the file reads the record.
            hooks.WriteStarted.Reset();
            hooks.WriteGate.Reset();
            Task held = Start(() => db.Put(B("held"), Value(200 * Kilobyte, 2)));
            Assert.True(hooks.WriteStarted.Wait(Timeout), "the held write did not start");
            Assert.Empty(db.RecordBuffers.Kept());

            // Three writers encode their records meanwhile and then share a group, whose leader copies them.
            Task[] queued = [.. Enumerable.Range(3, 3).Select(i => Start(() => db.Put(B($"queued {i}"), Value(200 * Kilobyte, (byte)i))))];
            Assert.True(SpinWait.SpinUntil(() => db.QueuedWriterCount == 3, Timeout), "the writers did not queue");
            Assert.Empty(db.RecordBuffers.Kept());

            hooks.WriteGate.Set();
            await Task.WhenAll([held, .. queued]).WaitAsync(Timeout);

            Assert.Equal(1, db.WriteGroupSizes()[3]);
            byte[][] kept = db.RecordBuffers.Kept();
            Assert.Equal(4, kept.Distinct().Count());
            Assert.Equal(4, kept.Length);
            Assert.Contains(first, kept);
        }

        using SolariumDb reopened = SolariumDb.Open(DbPath, scope.Options());
        Assert.Equal(Value(200 * Kilobyte, 1), reopened.Get(B("warm")));
        Assert.Equal(Value(200 * Kilobyte, 2), reopened.Get(B("held")));
        for (int i = 3; i < 6; i++)
            Assert.Equal(Value(200 * Kilobyte, (byte)i), reopened.Get(B($"queued {i}")));
    }

    [Theory]
    [MemberData(nameof(Environments.AvailableWithCommits), MemberType = typeof(Environments))]
    public async Task The_record_buffers_of_a_group_that_fails_are_not_reused(string environment, bool pipelined)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        int appends = 0;
        HookedEnvironment hooks = new(scope.Environment)
        {
            GatedPaths = IsLog,
            FailingPaths = path => IsLog(path) && Interlocked.Increment(ref appends) > 1,
        };
        DbOptions options = scope.Options() with { Environment = hooks, EnablePipelinedWrite = pipelined };

        using (SolariumDb db = SolariumDb.Open(DbPath, options))
        {
            using HookedEnvironment.GateRelease release = hooks.OpenGatesAtEnd();
            db.Put(B("before"), Value(200 * Kilobyte, 1));
            Assert.Single(db.RecordBuffers.Kept());

            // The held append succeeds, and the one of the group that queues behind it fails.
            hooks.FailWrites = true;
            hooks.WriteStarted.Reset();
            hooks.WriteGate.Reset();
            Task held = Start(() => db.Put(B("held"), B("small")));
            Assert.True(hooks.WriteStarted.Wait(Timeout), "the held write did not start");
            Task[] failing = [.. Enumerable.Range(0, 3).Select(i => Start(() => db.Put(B($"failed {i}"), Value(200 * Kilobyte, 2))))];
            Assert.True(SpinWait.SpinUntil(() => db.QueuedWriterCount == 3, Timeout), "the writers did not queue");
            hooks.WriteGate.Set();

            await held.WaitAsync(Timeout);
            foreach (Task task in failing)
                await Assert.ThrowsAsync<SolariumException>(() => task.WaitAsync(Timeout));
            Assert.Empty(db.RecordBuffers.Kept());

            // Nor is the buffer of a write that the failed database refuses.
            Assert.Throws<SolariumException>(() => db.Put(B("refused"), Value(200 * Kilobyte, 3)));
            Assert.Empty(db.RecordBuffers.Kept());
            Assert.Equal(Value(200 * Kilobyte, 1), db.Get(B("before")));
        }

        using SolariumDb reopened = SolariumDb.Open(DbPath, scope.Options());
        Assert.Equal(2, reopened.LatestSequenceNumber);
        Assert.Equal(Value(200 * Kilobyte, 1), reopened.Get(B("before")));
        Assert.Equal("small", S(reopened.Get(B("held"))));
    }

    [Theory]
    [MemberData(nameof(Environments.AvailableWithCommits), MemberType = typeof(Environments))]
    public async Task Large_and_small_batches_of_many_writers_replay_to_the_state_they_wrote(string environment, bool pipelined)
    {
        // More writers than the pool keeps buffers, and records it keeps, copies into groups and never keeps.
        const int threads = 12;
        const int batches = 18;
        int[] lengths = [100, 70 * Kilobyte, 150 * Kilobyte, 100, 300 * Kilobyte, 700 * Kilobyte, 100, 90 * Kilobyte, 1100 * Kilobyte, 200 * Kilobyte, 100];
        using EnvironmentScope scope = Environments.Create(environment);
        DbOptions options = scope.Options() with
        {
            EnablePipelinedWrite = pipelined,
            // No flush, so the reopen replays every record.
            DefaultColumnFamilyOptions = new ColumnFamilyOptions { WriteBufferSize = 256 * 1024 * Kilobyte },
        };

        using (SolariumDb db = SolariumDb.Open(DbPath, options))
        {
            await Task.WhenAll(Enumerable.Range(0, threads).Select(t => Start(() =>
            {
                for (int i = 0; i < batches; i++)
                {
                    int length = t == 0 && i == 5 ? 2200 * Kilobyte : lengths[(t + i) % lengths.Length];
                    WriteBatch batch = new WriteBatch().Put(B($"{t:D2}/{i:D2}/a"), Value(length / 2, Fill(t, i))).Put(B($"{t:D2}/{i:D2}/b"), Value(length - (length / 2), Fill(t, i)));
                    db.Write(batch, i % 6 == 0 ? WriteOptions.Synced : null);
                }
            }))).WaitAsync(TimeSpan.FromSeconds(120));

            Check(db);
            byte[][] kept = db.RecordBuffers.Kept();
            Assert.Equal(kept.Length, kept.Distinct().Count());
            Assert.All(kept, buffer => Assert.InRange(buffer.Length, 64 * Kilobyte, 2048 * Kilobyte));
        }

        using SolariumDb reopened = SolariumDb.Open(DbPath, options);
        Check(reopened);

        void Check(SolariumDb db)
        {
            Assert.Equal(2 * threads * batches, db.LatestSequenceNumber);
            for (int t = 0; t < threads; t++)
            {
                for (int i = 0; i < batches; i++)
                {
                    int length = t == 0 && i == 5 ? 2200 * Kilobyte : lengths[(t + i) % lengths.Length];
                    byte[] a = db.Get(B($"{t:D2}/{i:D2}/a"))!, b = db.Get(B($"{t:D2}/{i:D2}/b"))!;
                    Assert.Equal(length, a.Length + b.Length);
                    Assert.False(a.AsSpan().ContainsAnyExcept(Fill(t, i)), $"batch {i} of writer {t} has bytes of another record");
                    Assert.False(b.AsSpan().ContainsAnyExcept(Fill(t, i)), $"batch {i} of writer {t} has bytes of another record");
                }
            }
        }

        static byte Fill(int thread, int batch) => (byte)(1 + (thread * batches) + batch);
    }

    /// <summary>Deletes the directory of the test's database.</summary>
    public void Dispose() => _directory.Dispose();

    private static bool IsLog(string path) => path.EndsWith(".log", StringComparison.Ordinal);

    // On a thread of its own: a writer blocks, and a pool that other tests keep busy could start it too late.
    private static Task Start(Action write) => Task.Factory.StartNew(write, TaskCreationOptions.LongRunning);

    private static byte[] Value(int length, byte fill)
    {
        byte[] value = new byte[length];
        value.AsSpan().Fill(fill);
        return value;
    }

    private static WriteBatch Batch(int values, int valueLength, byte fill)
    {
        WriteBatch batch = new();
        for (int i = 0; i < values; i++)
            batch.Put(B($"key {i}"), Value(valueLength, fill));

        return batch;
    }
}
