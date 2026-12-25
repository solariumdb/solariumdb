using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using Solarium.Engine;
using Solarium.Storage;
using static Solarium.Tests.Text;

namespace Solarium.Tests;

/// <summary>
/// The zeros ahead of the records of a WAL file (<see cref="DbOptions.WalFillAheadBytes"/>): they never touch a
/// record, they are not part of the log, they are gone from a file that is closed, and a failure to write them
/// costs nothing but them.
/// </summary>
public sealed class WalFillTests : IDisposable
{
    private const int ZeroWrite = 4096;
    private static readonly byte[] Zeros = new byte[ZeroWrite];
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private readonly TempDirectory _directory = new();

    private string DbPath => _directory.Combine("db");

    private string LogPath => _directory.Combine("000001.log");

    // ── The log ──────────────────────────────────────────────────────────────────────────────────

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Records_go_over_the_zeros_without_a_change_of_the_file_length(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using WriteAheadLog log = Create(scope.Environment);
        Assert.Equal((3 * ZeroWrite, false), log.Fill(3 * ZeroWrite, Zeros));
        long filled = new FileInfo(LogPath).Length;
        Assert.Equal(log.Length + (3 * ZeroWrite), filled);

        for (int i = 1; i <= 20; i++)
            Append(log, i, sync: i % 2 == 0);

        Assert.Equal(filled, new FileInfo(LogPath).Length);
        Assert.True(log.Length < filled);
        Assert.Equal(Keys(1, 20), Replay(scope.Environment, _directory.Combine("copy.log"), copyOf: LogPath));
    }

    // What a process crash leaves: the records and the rest of the zeros.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void An_open_cuts_the_zeros_that_a_crash_left_after_the_records(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        long end;
        using (WriteAheadLog log = Create(scope.Environment))
        {
            log.Fill(10 * ZeroWrite, Zeros);
            for (int i = 1; i <= 5; i++)
                Append(log, i, sync: true);

            end = log.Length;
        }

        Assert.True(new FileInfo(LogPath).Length > end);
        Assert.Equal(Keys(1, 5), Replay(scope.Environment, LogPath));
        Assert.Equal(end, new FileInfo(LogPath).Length);
        Assert.Equal(Keys(1, 5), Replay(scope.Environment, LogPath, newest: false));
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_finished_log_holds_its_records_alone_and_takes_no_more_zeros(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        using WriteAheadLog log = Create(scope.Environment);
        Assert.True(log.WantsFill(ZeroWrite));
        log.Fill(10 * ZeroWrite, Zeros);
        Append(log, 1, sync: false);
        log.Finish();

        Assert.Equal(log.Length, new FileInfo(LogPath).Length);
        Assert.Equal(log.Length, log.DurableLength);
        Assert.False(log.WantsFill(ZeroWrite));
        Assert.Equal((0, false), log.Fill(10 * ZeroWrite, Zeros));
        Assert.Equal(log.Length, new FileInfo(LogPath).Length);

        // As a file that a newer one follows: anything after its records would fail this open.
        Assert.Equal(Keys(1, 1), Replay(scope.Environment, _directory.Combine("copy.log"), newest: false, copyOf: LogPath));
    }

    // Damage in the middle is still told from the end of the log: a record after it proves that the damaged
    // bytes had been flushed, with zeros after that record as without them.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Damage_to_flushed_records_refuses_to_open_with_zeros_after_them(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        long second;
        using (WriteAheadLog log = Create(scope.Environment))
        {
            log.Fill(10 * ZeroWrite, Zeros);
            Append(log, 1, sync: true);
            second = log.Length;
            Append(log, 2, sync: true);
            Append(log, 3, sync: true);
        }

        byte[] bytes = File.ReadAllBytes(LogPath);
        bytes[second + 20] ^= 0xFF;
        File.WriteAllBytes(LogPath, bytes);

        SolariumException e = Assert.Throws<SolariumException>(() => Replay(scope.Environment, LogPath));
        Assert.True(e.IsCorruption);
        Assert.Contains($"offset {second}", e.Message, StringComparison.Ordinal);
    }

    // Zeros that reach the file after a record would erase it. So an append that lands where a write of zeros is
    // in flight waits for it.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public async Task An_append_waits_for_the_zeros_in_flight_where_it_lands(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        WalFillEnvironment fill = new(scope.Environment);
        using WriteAheadLog log = Create(fill);
        using WalFillEnvironment.GateRelease release = fill.OpenGateAtEnd();
        fill.ZeroGate.Reset();
        Task filling = Task.Run(() => log.Fill(2 * ZeroWrite, Zeros));
        Assert.True(fill.ZerosStarted.Wait(Timeout));

        Task append = Task.Run(() => Append(log, 1, sync: true));
        await Task.Delay(200);
        Assert.False(append.IsCompleted, "the append did not wait for the zeros in flight");

        fill.ZeroGate.Set();
        await append.WaitAsync(Timeout);
        await filling.WaitAsync(Timeout);
        Assert.Equal(Keys(1, 1), Replay(scope.Environment, _directory.Combine("copy.log"), copyOf: LogPath));
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public async Task An_append_before_the_zeros_in_flight_does_not_wait_for_them(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        WalFillEnvironment fill = new(scope.Environment);
        using WriteAheadLog log = Create(fill);
        using WalFillEnvironment.GateRelease release = fill.OpenGateAtEnd();
        log.Fill(ZeroWrite, Zeros);

        fill.ZeroGate.Reset();
        fill.ZerosStarted.Reset();
        Task filling = Task.Run(() => log.Fill(4 * ZeroWrite, Zeros));
        Assert.True(fill.ZerosStarted.Wait(Timeout));
        await Task.Run(() => Append(log, 1, sync: true)).WaitAsync(Timeout);
        Assert.False(filling.IsCompleted);

        fill.ZeroGate.Set();
        await filling.WaitAsync(Timeout);
        Assert.Equal(Keys(1, 1), Replay(scope.Environment, _directory.Combine("copy.log"), copyOf: LogPath));
    }

    // One thread appends, records of a few bytes to several zero writes, and one fills as fast as it can, so the
    // two meet at the end of the zeros all the time.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void No_record_is_lost_under_zeros_while_appends_overtake_the_filling(string environment)
    {
        const int Records = 4000;
        using EnvironmentScope scope = Environments.Create(environment);
        using WriteAheadLog log = Create(scope.Environment);
        bool done = false;
        long written = 0;
        Exception? failure = null;
        Thread filler = new(() =>
        {
            try
            {
                byte[] zeros = new byte[512];
                while (!Volatile.Read(ref done))
                    written += log.Fill(2048, zeros).Written;
            }
            catch (Exception e)
            {
                failure = e;
            }
        });
        filler.Start();
        Random random = new(7);
        for (int i = 1; i <= Records; i++)
            Append(log, i, sync: false, valueLength: random.Next(20) == 0 ? random.Next(8192) : random.Next(200));

        Volatile.Write(ref done, true);
        filler.Join();
        Assert.Null(failure);
        Assert.True(written > 0);
        log.Finish();
        Assert.Equal(Keys(1, Records), Replay(scope.Environment, _directory.Combine("copy.log"), newest: false, copyOf: LogPath));
    }

    // ── The database ─────────────────────────────────────────────────────────────────────────────

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_synced_write_starts_the_filling_and_the_close_cuts_the_zeros(string environment)
    {
        const int Ahead = 1 << 20;
        using EnvironmentScope scope = Environments.Create(environment);
        string wal;
        long size;
        using (SolariumDb db = SolariumDb.Open(DbPath, scope.Options() with { WalFillAheadBytes = Ahead }))
        {
            wal = Assert.Single(Directory.GetFiles(DbPath, "*.log"));
            db.Put(B("unsynced"), B("1"));
            Assert.Equal((0, 0, 0), db.WalFills());

            db.Put(B("synced"), B("2"), options: WriteOptions.Synced);
            WaitFor(() => db.WalFills().Fills == 1, "the filling");
            Assert.True(new FileInfo(wal).Length >= Ahead);

            // The amount of log, not the length of the file.
            size = long.Parse(db.GetProperty("solarium.live-wal-files-size")!, CultureInfo.InvariantCulture);
            Assert.InRange(size, 1, 200);
        }

        Assert.Equal(size, new FileInfo(wal).Length);
        using SolariumDb reopened = SolariumDb.Open(DbPath, scope.Options());
        Assert.Equal("1", S(reopened.Get(B("unsynced"))));
        Assert.Equal("2", S(reopened.Get(B("synced"))));
    }

    // Each switch of a memtable starts a new WAL file. The test copies the files while the database is open, as a
    // process crash leaves them: a file with a newer one after it that ended in zeros would fail the open.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_rotated_file_has_no_zeros_and_a_crash_after_it_reopens_with_every_write(string environment)
    {
        const int Ahead = 64 * 1024;
        using EnvironmentScope scope = Environments.Create(environment);
        string crashed = _directory.Combine("crashed");
        DbOptions options = scope.Options(createMissingColumnFamilies: true) with { WalFillAheadBytes = Ahead };
        using (SolariumDb db = SolariumDb.Open(DbPath, options, ["idle"]))
        {
            // One unflushed entry of a family that never flushes keeps every WAL file alive.
            db.Put(B("kept"), B("0"), db.GetColumnFamily("idle"), WriteOptions.Synced);
            for (int file = 0; file < 4; file++)
            {
                long fills = db.WalFills().Fills;
                db.Put(B($"k{file}"), B($"v{file}"), options: WriteOptions.Synced);
                WaitFor(() => db.WalFills().Fills > fills || file == 0, "the filling of the current file");
                db.Flush();
            }

            db.Put(B("last"), B("5"), options: WriteOptions.Synced);
            string[] files = [.. Directory.GetFiles(DbPath, "*.log").Order(StringComparer.Ordinal)];
            Assert.Equal(5, files.Length);
            long log = long.Parse(db.GetProperty("solarium.live-wal-files-size")!, CultureInfo.InvariantCulture);
            Assert.InRange(files[..^1].Sum(f => new FileInfo(f).Length), 1, log);
            CopyDirectory(DbPath, crashed);
        }

        using SolariumDb reopened = SolariumDb.Open(crashed, scope.Options(), ["idle"]);
        Assert.Equal("0", S(reopened.Get(B("kept"), reopened.GetColumnFamily("idle"))));
        for (int file = 0; file < 4; file++)
            Assert.Equal($"v{file}", S(reopened.Get(B($"k{file}"))));

        Assert.Equal("5", S(reopened.Get(B("last"))));
    }

    // Writers of synced and unsynced batches, and switches that rotate the WAL while the filling runs.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Every_write_of_many_writers_survives_the_filling_the_rotations_and_a_reopen(string environment)
    {
        const int Writers = 6;
        const int Writes = 400;
        using EnvironmentScope scope = Environments.Create(environment);
        DbOptions options = scope.Options() with
        {
            WalFillAheadBytes = 16 * 1024,
            DefaultColumnFamilyOptions = new ColumnFamilyOptions { WriteBufferSize = 128 * 1024, MaxWriteBufferNumber = 4 },
        };
        using (SolariumDb db = SolariumDb.Open(DbPath, options))
        {
            Parallel.For(0, Writers, new ParallelOptions { MaxDegreeOfParallelism = Writers }, writer =>
            {
                for (int i = 0; i < Writes; i++)
                    db.Put(B($"{writer}-{i:D4}"), B($"{writer}.{i}." + new string('v', (i * 37) % 700)), options: i % 4 == 0 ? WriteOptions.Synced : null);
            });
            Assert.True(db.WalFills().Fills > 0);
            Assert.Equal(0, db.WalFills().FailedWrites);
            Check(db);
        }

        using SolariumDb reopened = SolariumDb.Open(DbPath, options);
        Check(reopened);

        static void Check(SolariumDb db)
        {
            for (int writer = 0; writer < Writers; writer++)
                for (int i = 0; i < Writes; i++)
                    Assert.Equal($"{writer}.{i}." + new string('v', (i * 37) % 700), S(db.Get(B($"{writer}-{i:D4}"))));
        }
    }

    // ── Failures ─────────────────────────────────────────────────────────────────────────────────

    // A full disk: the write of zeros fails with part of them in the file. Nothing is lost, so writes go on, over
    // those zeros and past them, and the next WAL file is filled again.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_failed_write_of_zeros_stops_the_filling_of_that_file_and_no_write(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        WalFillEnvironment fill = new(scope.Environment) { FailZerosFrom = 0 };
        using (SolariumDb db = SolariumDb.Open(DbPath, scope.Options() with { Environment = fill, WalFillAheadBytes = 8 * 1024 }))
        {
            db.Put(B("first"), B("1"), options: WriteOptions.Synced);
            WaitFor(() => db.WalFills().FailedWrites == 1, "the failed write");
            for (int i = 0; i < 100; i++)
                db.Put(B($"k{i:D3}"), B(new string('v', 200)), options: WriteOptions.Synced);

            Assert.Equal((0, 0, 1), db.WalFills());

            fill.FailZerosFrom = long.MaxValue;
            db.Flush();
            db.Put(B("next file"), B("2"), options: WriteOptions.Synced);
            WaitFor(() => db.WalFills().Fills == 1, "the filling of the next file");
        }

        using SolariumDb reopened = SolariumDb.Open(DbPath, scope.Options());
        Assert.Equal("1", S(reopened.Get(B("first"))));
        Assert.Equal(new string('v', 200), S(reopened.Get(B("k099"))));
        Assert.Equal("2", S(reopened.Get(B("next file"))));
    }

    // A flush covers the records too, and a system reports a failed one once, so it cannot be ignored.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_failed_flush_of_the_zeros_stops_writes_but_not_reads(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        WalFillEnvironment fill = new(scope.Environment) { FailZeroFlushes = true };
        using (SolariumDb db = SolariumDb.Open(DbPath, scope.Options() with { Environment = fill, WalFillAheadBytes = 8 * 1024 }))
        {
            db.Put(B("a"), B("1"), options: WriteOptions.Synced);
            SolariumException? stopped = null;
            WaitFor(() =>
            {
                stopped = Record.Exception(() => db.Put(B("b"), B("2"))) as SolariumException;
                return stopped is not null;
            }, "the writes to stop");
            Assert.Contains("after zeros were written ahead of its records", stopped!.InnerException!.Message, StringComparison.Ordinal);
            Assert.False(stopped.IsCorruption);
            Assert.Equal("1", S(db.Get(B("a"))));
        }

        using SolariumDb reopened = SolariumDb.Open(DbPath, scope.Options());
        Assert.Equal("1", S(reopened.Get(B("a"))));
        reopened.Put(B("b"), B("3"), options: WriteOptions.Synced);
        Assert.Equal("3", S(reopened.Get(B("b"))));
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void A_log_whose_zeros_failed_to_flush_does_not_finish_as_durable(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        WalFillEnvironment fill = new(scope.Environment) { FailZeroFlushes = true };
        using WriteAheadLog log = Create(fill);
        Append(log, 1, sync: false);
        long durable = log.DurableLength;
        Assert.Throws<IOException>(() => log.Fill(ZeroWrite, Zeros));

        Assert.False(log.WantsFill(ZeroWrite));
        Assert.Equal(durable, log.DurableLength);
        Assert.Throws<IOException>(log.Finish);
    }

    // The close ends a filling in progress; it must not wait for all of it, nor cut the file under it.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public async Task A_close_during_the_filling_waits_for_the_write_in_flight_and_leaves_the_records_alone(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        WalFillEnvironment fill = new(scope.Environment);
        fill.ZeroGate.Reset();
        SolariumDb db = SolariumDb.Open(DbPath, scope.Options() with { Environment = fill, WalFillAheadBytes = 64L * 1024 * 1024 });
        using WalFillEnvironment.GateRelease release = fill.OpenGateAtEnd();
        Task put = Task.Run(() => db.Put(B("a"), B("1"), options: WriteOptions.Synced));
        await put.WaitAsync(Timeout);
        Assert.True(fill.ZerosStarted.Wait(Timeout));

        Task close = Task.Run(db.Dispose);
        await Task.Delay(100);
        Assert.False(close.IsCompleted);
        fill.ZeroGate.Set();
        await close.WaitAsync(Timeout);

        Assert.True(new FileInfo(Assert.Single(Directory.GetFiles(DbPath, "*.log"))).Length < 100);
        using SolariumDb reopened = SolariumDb.Open(DbPath, scope.Options());
        Assert.Equal("1", S(reopened.Get(B("a"))));
    }

    [Fact]
    public void A_negative_size_is_refused()
    {
        ArgumentException e = Assert.Throws<ArgumentException>(() => SolariumDb.Open(DbPath, new DbOptions { WalFillAheadBytes = -1 }));
        Assert.Contains("WalFillAheadBytes", e.Message, StringComparison.Ordinal);
    }

    /// <summary>Deletes the temporary directory.</summary>
    public void Dispose() => _directory.Dispose();

    // A log as the database creates it: with a second handle for the zeros.
    private WriteAheadLog Create(IStorageEnvironment environment) =>
        WriteAheadLog.Create(environment.OpenFile(LogPath), environment.OpenFile(LogPath));

    private static void Append(WriteAheadLog log, long sequence, bool sync, int valueLength = 10)
    {
        // Values of 0xFF, so zeros over any byte of a record break its checksum.
        byte[] value = new byte[valueLength];
        value.AsSpan().Fill(0xFF);
        ArrayBufferWriter<byte> record = new();
        WriteAheadLog.EncodeBatch(record, sequence, [new WalOperation(OperationKind.Put, 0, B($"k{sequence}"), value)], durableOffset: log.DurableLength);
        log.Append(record.WrittenSpan, sync);
    }

    private static List<string> Keys(int first, int last) => [.. Enumerable.Range(first, last - first + 1).Select(i => $"{i} k{i}")];

    // The records of the log at path, or of a copy of another file made there first.
    private static List<string> Replay(IStorageEnvironment environment, string path, bool newest = true, string? copyOf = null)
    {
        if (copyOf is not null)
            CopyFile(copyOf, path);

        List<string> replayed = [];
        IStorageFile file = environment.OpenFile(path);
        try
        {
            using WriteAheadLog log = WriteAheadLog.Open(file, (first, operations) =>
            {
                foreach (WalOperation operation in operations)
                    replayed.Add($"{first++} {S(operation.Key)}");
            }, newest);
        }
        catch
        {
            file.Dispose();
            throw;
        }

        return replayed;
    }

    private static void CopyDirectory(string source, string target)
    {
        Directory.CreateDirectory(target);
        foreach (string path in Directory.GetFiles(source))
            if (Path.GetFileName(path) != "LOCK")
                CopyFile(path, Path.Combine(target, Path.GetFileName(path)));
    }

    // Through a stream that shares the file, since the database or the log still has it open.
    private static void CopyFile(string source, string target)
    {
        using FileStream from = new(source, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        using FileStream to = new(target, FileMode.Create);
        from.CopyTo(to);
    }

    private static void WaitFor(Func<bool> condition, string what)
    {
        Stopwatch clock = Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(clock.Elapsed < Timeout, $"Waited too long for {what}.");
            Thread.Sleep(1);
        }
    }
}
