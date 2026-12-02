using System.Text;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Solarium.Storage;
using Solarium.Tests;

namespace Solarium.Kahuna.Tests;

/// <summary>
/// An offline restore builds a store for a node that starts a new Raft log at index 1. The backup image keeps
/// the source node's application-durability floors, which count entries of the source's log. A floor kept in
/// the restored store is above the new log's entries, and Kommander then skips each committed entry at or below
/// it at a restart: a crash before the flush loses acknowledged writes. Kahuna's restore therefore removes every
/// floor through <see cref="IPersistenceBackend.RemoveAllDurabilityFloors"/>, and refuses to publish a store whose
/// engine keeps floors and cannot remove them. These tests check the removal on Solarium's store, and that a
/// node restored onto it keeps every acknowledged write after a kill. Ported from Kahuna's
/// <c>TestRestoredStoreDurabilityFloor</c>.
/// </summary>
public sealed class TestRestoredStoreDurabilityFloor : IDisposable
{
    private const string StorageRevision = "restore-floor";

    private const string WalRevision = "restore-floor-wal";

    private const int SourceKeys = 60;

    private const int KeysAfterRestore = 10;

    private readonly TempDirectory _directory = new();

    public void Dispose() => _directory.Dispose();

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public void RemoveAllDurabilityFloors_RemovesTheFloorOfEveryPartition_AndKeepsTheRows(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        string path = _directory.Combine("backend");

        using (SolariumPersistenceBackend backend = Open(scope.Environment, path))
        {
            // A store with no floor at all is a no-op, not a failure.
            Assert.True(backend.RemoveAllDurabilityFloors());

            Assert.True(backend.StoreKeyValues([MakeItem("floor/k", 3)]));
            Assert.True(backend.StoreDurabilityFloors([(0, 12), (1, 627), (7, 40)]));
            Assert.Equal(627, backend.GetDurabilityFloor(1));

            Assert.True(backend.RemoveAllDurabilityFloors());

            Assert.Equal(-1, backend.GetDurabilityFloor(0));
            Assert.Equal(-1, backend.GetDurabilityFloor(1));
            Assert.Equal(-1, backend.GetDurabilityFloor(7));
            Assert.NotNull(backend.GetKeyValue("floor/k"));

            // The store only raises a floor; after the removal a low floor is stored as given.
            Assert.True(backend.StoreDurabilityFloors([(1, 5)]));
            Assert.Equal(5, backend.GetDurabilityFloor(1));
        }

        using SolariumPersistenceBackend reopened = Open(scope.Environment, path);
        Assert.Equal(5, reopened.GetDurabilityFloor(1));
        Assert.Equal(-1, reopened.GetDurabilityFloor(0));
        Assert.Equal(-1, reopened.GetDurabilityFloor(7));
        Assert.NotNull(reopened.GetKeyValue("floor/k"));
    }

    [Theory]
    [MemberData(nameof(Environments.Available), MemberType = typeof(Environments))]
    public async Task RestoredNode_KeepsAcknowledgedWrites_AfterAKillBeforeTheFlush(string environment)
    {
        using EnvironmentScope scope = Environments.Create(environment);
        CancellationToken ct = TestContext.Current.CancellationToken;

        string sourceStorage = _directory.Combine("source_store");
        string sourceWal = _directory.Combine("source_wal");
        string backupDir = _directory.Combine("backups");
        string restored = Path.Combine(_directory.Path, "restores", "r1");
        string restoredWal = _directory.Combine("restored_wal");

        // ── The source node writes, flushes, takes a full backup and restores it offline. ──
        {
            await using EmbeddedKahunaNode source = new(Options(scope.Environment, sourceStorage, sourceWal, backupDir, writerDelayMs: 1000));
            await source.StartAsync(ct);
            await source.WaitForLeaderForKeyAsync("restored/0", ct);

            for (int i = 0; i < SourceKeys; i++)
                await SetAsync(source, $"restored/{i}", "source", ct);

            await source.FlushAsync();

            KahunaBackupInfo full = await source.Kahuna.TakeFullBackupAsync(ct);
            KahunaRestoreResponse restore = await source.Kahuna.RestoreToAsync(full.BackupId, restored, targetTimeMs: 0, ct);
            Assert.Equal(KahunaBackupOutcome.Ok, restore.Outcome);
        }

        // The source store certifies more entries than the restored node writes below: this is the condition
        // under which a floor kept in the restored store hides the restored node's own entries.
        long sourceFloor = ReadFloor(scope.Environment, sourceStorage, partitionId: 1);
        Assert.True(sourceFloor >= SourceKeys, $"the source floor is {sourceFloor}");

        // The restore removed every floor and kept the rows.
        using (SolariumPersistenceBackend restoredStore = Open(scope.Environment, restored))
        {
            Assert.Equal(-1, restoredStore.GetDurabilityFloor(0));
            Assert.Equal(-1, restoredStore.GetDurabilityFloor(1));
            Assert.NotNull(restoredStore.GetKeyValue("restored/0"));
        }

        RecordingLogProvider recorder = new();
        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.AddProvider(recorder).SetMinimumLevel(LogLevel.Warning));

        // ── A node starts on the restored directory with an empty WAL, writes, and is killed. The flush timer is
        // stretched so that no flush runs, and the dispose drops the queued writes as a kill does. ──
        {
            await using EmbeddedKahunaNode node = new(Options(scope.Environment, restored, restoredWal, backupDir: "", writerDelayMs: 600_000), loggerFactory);
            await node.StartAsync(ct);
            await node.WaitForLeaderForKeyAsync("after-restore/0", ct);

            for (int i = 0; i < KeysAfterRestore; i++)
                await SetAsync(node, $"after-restore/{i}", "crash", ct);

            // Every entry of the new log is at or below the source floor.
            long maxLog = node.Raft.WalAdapter.GetMaxLog(1);
            Assert.True(maxLog <= sourceFloor, $"the restored node's log reaches {maxLog}, above the source floor {sourceFloor}");
        }

        // ── Restart on the same directory and WAL. ──
        {
            await using EmbeddedKahunaNode node = new(Options(scope.Environment, restored, restoredWal, backupDir: "", writerDelayMs: 600_000), loggerFactory);
            await node.StartAsync(ct);
            await node.WaitForLeaderForKeyAsync("after-restore/0", ct);

            List<string> lost = [];
            for (int i = 0; i < KeysAfterRestore; i++)
            {
                if (!await ExistsAsync(node, $"after-restore/{i}", "crash", ct))
                    lost.Add($"after-restore/{i}");
            }

            Assert.True(lost.Count == 0, $"acknowledged writes lost after the kill: {string.Join(", ", lost)}");

            for (int i = 0; i < SourceKeys; i += 10)
                Assert.True(await ExistsAsync(node, $"restored/{i}", "source", ct), $"restored/{i} is missing");
        }

        // Neither start found a floor above the log it opened.
        Assert.Empty(recorder.Containing("is above the last checkpoint"));
    }

    // One node on a Solarium store and a synced Solarium WAL.
    private static EmbeddedKahunaOptions Options(IStorageEnvironment environment, string storagePath, string walPath, string backupDir, int writerDelayMs)
    {
        StorageProviders providers = StorageProviders.CreateDefault();
        providers.Register(new SolariumPersistenceBackendProvider(environment));
        providers.Register(new SolariumWalProvider(environment));
        return new EmbeddedKahunaOptions
        {
            InitialPartitions = 1,
            Storage = SolariumPersistenceBackendProvider.TypeName,
            StoragePath = storagePath,
            StorageRevision = StorageRevision,
            StorageProviders = providers,
            WalStorage = SolariumPersistenceBackendProvider.TypeName,
            WalPath = walPath,
            WalRevision = WalRevision,
            WalSyncWrites = true,
            BackupDir = backupDir,
            DirtyObjectsWriterDelay = writerDelayMs,

            // A start that finds no leader fails its test. By default it waits without end, and the run hangs.
            StartupLeaderWait = TimeSpan.FromSeconds(60),
        };
    }

    private static async Task SetAsync(EmbeddedKahunaNode node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task<bool> ExistsAsync(EmbeddedKahunaNode node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        if (type != KeyValueResponseType.Get)
            return false;

        Assert.Equal(Encoding.UTF8.GetBytes(value), entry!.Value);
        return true;
    }

    private static long ReadFloor(IStorageEnvironment environment, string storagePath, int partitionId)
    {
        using SolariumPersistenceBackend backend = Open(environment, storagePath);
        return backend.GetDurabilityFloor(partitionId);
    }

    private static SolariumPersistenceBackend Open(IStorageEnvironment environment, string path) =>
        new(path, StorageRevision, NullLogger.Instance, environment);

    private static PersistenceRequestItem MakeItem(string key, long revision) =>
        new(key,
            Encoding.UTF8.GetBytes("val" + revision),
            revision: revision,
            expiresNode: 0, expiresPhysical: 0, expiresCounter: 0,
            lastUsedNode: 0, lastUsedPhysical: 0, lastUsedCounter: 0,
            lastModifiedNode: 0, lastModifiedPhysical: 0,
            lastModifiedCounter: 0,
            state: (int)KeyValueState.Set);

    /// <summary>Records every formatted log line that reaches it, so a test can assert on what a node said.</summary>
    private sealed class RecordingLogProvider : ILoggerProvider
    {
        private readonly Lock _gate = new();

        private readonly List<string> _lines = [];

        /// <summary>Every recorded line that contains <paramref name="fragment"/>, in order.</summary>
        public IReadOnlyList<string> Containing(string fragment)
        {
            lock (_gate)
                return [.. _lines.Where(line => line.Contains(fragment, StringComparison.Ordinal))];
        }

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(this);

        public void Dispose()
        {
        }

        private sealed class RecordingLogger(RecordingLogProvider owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                string message = formatter(state, exception);

                lock (owner._gate)
                    owner._lines.Add(message);
            }
        }
    }
}
