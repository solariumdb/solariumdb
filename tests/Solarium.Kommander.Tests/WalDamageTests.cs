using System.Globalization;
using Kommander.Data;
using Kommander.WAL;
using Solarium.Storage;
using Solarium.Tests;

namespace Solarium.Kommander.Tests;

/// <summary>
/// Damage to the WAL files of a copy of a live <see cref="SolariumWAL"/>, the image that a crash leaves: a flipped
/// bit, a cut, zeros or garbage. A synced row that is gone must never be silent. Either the database refuses to open
/// with a corruption, or the open records the lost-synced-writes verdict, or the watermark of the acknowledged rows
/// is above the log, and Kommander then quarantines the partition. An image without damage gives none of the three.
/// Ported from Kommander's <c>TestRocksDbLogReuse</c> at commit e4ab75b, whose other tests are about the log files
/// that RocksDB reuses, which Solarium does not do.
/// </summary>
/// <remarks>
/// <c>SOLARIUM_WAL_DAMAGE_ITERATIONS</c> and <c>SOLARIUM_WAL_DAMAGE_SEED</c> change the number of images and the first
/// seed; a failure names its seed. When the background flushes end is not fixed by the seed, so a seed can give
/// another file layout on the next run.
/// </remarks>
public sealed class WalDamageTests(ITestOutputHelper output) : IDisposable
{
    private const int Partition = 1;

    private readonly TempDirectory _directory = new();

    /// <summary>Deletes the test's directory.</summary>
    public void Dispose() => _directory.Dispose();

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Random_damage_that_loses_a_synced_row_is_never_silent(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        int iterations = Setting("SOLARIUM_WAL_DAMAGE_ITERATIONS", 40);
        int firstSeed = Setting("SOLARIUM_WAL_DAMAGE_SEED", 1);
        int refused = 0;
        int reported = 0;
        int quarantined = 0;
        int healthy = 0;
        int undamaged = 0;
        for (int seed = firstSeed; seed < firstSeed + iterations; seed++)
        {
            Random random = new(seed);
            string live = _directory.Combine($"live-{seed}");
            string image = _directory.Combine($"image-{seed}");
            SolariumWalOptions options = new()
            {
                ShardWriteBufferSizeBytes = 64 * 1024,
                WalFillAheadBytes = random.Next(3) == 0 ? 128 * 1024 : 0,
            };
            long synced = WriteRowsAndCopy(scope.Environment, live, image, options, random);
            string damage = DamageAWalFile(image, random);
            if (damage == "none")
                undamaged++;

            SolariumWAL reopened;
            try
            {
                reopened = Wals.Open(scope.Environment, image, syncWrites: true, options);
            }
            catch (SolariumException e) when (e.IsCorruption)
            {
                Assert.True(damage != "none", $"seed {seed}: an image with no damage did not open: {e.Message}");
                refused++;
                DeleteRun();
                continue;
            }

            using (reopened)
            {
                HashSet<long> present = [.. reopened.ReadLogs(Partition).Select(row => row.Id)];
                long missing = 0;
                for (long id = 1; id <= synced; id++)
                    if (!present.Contains(id))
                        missing++;

                // The ledger is blind to one shape: the metadata family was flushed through the last attested write,
                // and the damage then took every record of the WAL file, which leaves it as an open creates it. The
                // watermark is in the flushed table then, so it did not go with the rows.
                string? verdict = ((IWAL)reopened).GetLostSyncedWritesReason(Partition);
                bool belowTheWatermark = reopened.GetMaxLog(Partition) < reopened.GetAcknowledgedPresence(Partition);
                if (missing > 0)
                    Assert.True(verdict is not null || belowTheWatermark, $"seed {seed}: {damage} lost {missing} of {synced} synced rows and the open reported nothing");
                else if (damage == "none")
                    Assert.True(verdict is null && !belowTheWatermark, $"seed {seed}: an image with no damage was reported as a loss: {verdict ?? "its watermark is above its log"}");

                if (verdict is not null)
                    reported++;
                else if (belowTheWatermark)
                    quarantined++;
                else
                    healthy++;
            }

            DeleteRun();

            void DeleteRun()
            {
                Directory.Delete(live, recursive: true);
                Directory.Delete(image, recursive: true);
            }
        }

        // Each of these outcomes must be common, or the test shows little. The watermark alone is rare.
        string counts = $"{refused} opens refused, {reported} losses reported by the ledger, {quarantined} by the watermark alone, {healthy} healthy, and {undamaged} images had no damage";
        output.WriteLine(counts);
        Assert.True(refused >= iterations / 20 && reported >= iterations / 20 && healthy >= iterations / 20 && undamaged >= iterations / 20, counts);
    }

    // The zeros start and end between two records, so each record that is left passes its checksum. The replay must not
    // skip the zeros and go on, and the durable offset of a later record proves that the zeroed records had been
    // flushed. RocksDB's replay skips such a region with no report, and Kommander's RocksDbReplayWitness exists for that
    // reason.
    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void Zeros_over_whole_records_in_the_middle_of_the_wal_refuse_the_open(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        foreach (int firstZeroed in (int[])[0, 10])
        {
            string root = _directory.Combine($"zeros-{firstZeroed}");
            List<long> ends = [];
            string log;

            // Without zeros ahead of the records, so that the file's length is the end of its last record.
            using (SolariumWAL wal = Wals.Open(scope.Environment, root, syncWrites: true, new SolariumWalOptions { WalFillAheadBytes = 0 }))
            {
                log = Assert.Single(WalFiles(root));
                ends.Add(new FileInfo(log).Length);
                for (long id = 1; id <= 20; id++)
                {
                    Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(id, new byte[256])])]));
                    ends.Add(new FileInfo(log).Length);
                }
            }

            using (FileStream file = File.Open(log, FileMode.Open, FileAccess.Write))
            {
                file.Position = ends[firstZeroed];
                file.Write(new byte[ends[firstZeroed + 5] - ends[firstZeroed]]);
            }

            SolariumException refused = Assert.Throws<SolariumException>(() => Wals.Open(scope.Environment, root, syncWrites: true));
            Assert.True(refused.IsCorruption);
            Assert.Contains($"corrupt at offset {ends[firstZeroed]}", refused.Message);
        }
    }

    // ── Scaffolding ──────────────────────────────────────────────────────────────────────────────

    // Rows in one partition, some synced, over several WAL files; then a copy of the directory while the WAL is open.
    // Returns the last id that a sync made durable.
    private static long WriteRowsAndCopy(IStorageEnvironment environment, string live, string image, SolariumWalOptions options, Random random)
    {
        using SolariumWAL wal = Wals.Open(environment, live, syncWrites: true, options);
        int synced = random.Next(20, 160);
        int size = random.Next(2) == 0 ? random.Next(40, 400) : random.Next(2_000, 9_000);
        int metadataFlush = random.Next(3) == 0 ? random.Next(1, synced + 1) : 0;
        for (long id = 1; id <= synced; id++)
        {
            // A sync covers every record before it, so the last one makes all of them durable.
            bool sync = id == synced || random.Next(10) == 0;
            Assert.Equal(
                RaftOperationStatus.Success,
                ((IWAL)wal).Write([(Partition, [Row(id, RandomBytes(random, random.Next(size / 2, size * 2)))])], sync, new Dictionary<int, long> { [Partition] = id }));
            if (id == metadataFlush)
                wal.FlushMetadataForTesting();
        }

        for (int i = random.Next(4); i > 0; i--)
            Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(wal.GetMaxLog(Partition) + 1, RandomBytes(random, size))])], sync: false));

        CopyEngine(live, image);
        return synced;
    }

    // Damages one WAL file of the image and says how; "none" leaves the image as the crash left it.
    private static string DamageAWalFile(string image, Random random)
    {
        string[] logs = WalFiles(image);
        string log = random.Next(3) == 0 ? logs[random.Next(logs.Length)] : logs[^1];
        using FileStream file = File.Open(log, FileMode.Open, FileAccess.ReadWrite);
        long at = random.NextInt64(random.Next(2) == 0 ? file.Length : Math.Max(1, file.Length / 8));
        string name = Path.GetFileName(log);
        switch (random.Next(5))
        {
            case 0:
                return "none";

            case 1:
                file.Position = at;
                int value = file.ReadByte();
                file.Position = at;
                file.WriteByte((byte)(value ^ (1 << random.Next(8))));
                return $"one flipped bit at {at} of {name}";

            case 2:
                file.SetLength(at);
                return $"a cut at {at} of {name}";

            case 3:
                at = at / 512 * 512;
                file.Position = at;
                file.Write(new byte[Math.Min(512 << random.Next(8), file.Length - at)]);
                return $"zeros at {at} of {name}";

            default:
                at = at / 4096 * 4096;
                file.Position = at;
                file.Write(RandomBytes(random, (int)Math.Min(4096 << random.Next(4), file.Length - at)));
                return $"garbage at {at} of {name}";
        }
    }

    // Copies the engine's directory while the WAL is open, without its lock file. A crash stops at one instant and a
    // copy takes time, so the copy repeats until no file came, went or grew during it.
    private static void CopyEngine(string live, string image)
    {
        string source = Path.Combine(live, "wal");
        string target = Path.Combine(image, "wal");
        for (int attempt = 0; attempt < 200; attempt++)
        {
            string before = Listing(source);
            if (Directory.Exists(target))
                Directory.Delete(target, recursive: true);

            Directory.CreateDirectory(target);
            try
            {
                foreach (string file in Directory.GetFiles(source))
                {
                    if (Path.GetFileName(file) == "LOCK")
                        continue;

                    using FileStream input = new(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                    using FileStream copy = new(Path.Combine(target, Path.GetFileName(file)), FileMode.Create, FileAccess.Write);
                    input.CopyTo(copy);
                }

                if (Listing(source) == before)
                    return;
            }
            catch (FileNotFoundException)
            {
                // The engine deleted the file after the listing.
            }

            Thread.Sleep(20);
        }

        Assert.Fail("the engine changed its files during every copy");
    }

    private static string Listing(string directory) => string.Join('|', new DirectoryInfo(directory).GetFiles()
        .OrderBy(file => file.Name, StringComparer.Ordinal)
        .Select(file => string.Create(CultureInfo.InvariantCulture, $"{file.Name}:{(file.Exists ? file.Length : -1)}")));

    // The WAL files of an engine directory, the oldest first.
    private static string[] WalFiles(string root) =>
        [.. Directory.GetFiles(Path.Combine(root, "wal"), "*.log").Order(StringComparer.Ordinal)];

    private static RaftLog Row(long id, byte[] data) =>
        new() { Id = id, Term = 1, Type = RaftLogType.Proposed, LogType = "damage", LogData = data };

    private static byte[] RandomBytes(Random random, int length)
    {
        byte[] bytes = new byte[length];
        random.NextBytes(bytes);
        return bytes;
    }

    private static int Setting(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), CultureInfo.InvariantCulture, out int value) ? value : fallback;
}
