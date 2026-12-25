# SolariumDb.Kahuna

A [Kahuna](https://github.com/kahunakv/kahuna) storage engine on Solarium, an embedded key-value store for .NET
with RocksDB's API, written in managed code. It provides both engines a Kahuna node uses, so a node runs with
no native RocksDB library:

- `--storage solarium`: the key-value and lock data (`SolariumPersistenceBackendProvider`), a port of Kahuna's
  RocksDB backend with the same rows, keys and column families;
- `--wal-storage solarium`: the Raft log (`SolariumWalProvider`), on `SolariumWAL` from `SolariumDb.Kommander`.

## Use it

Publish the package and load it into the Kahuna server as an extension assembly. Give `-f` the framework
that the server runs on, `net10.0` or `net11.0`:

```sh
dotnet publish -c Release -f net10.0 -o /opt/kahuna/solarium

kahuna-server --extension-assembly /opt/kahuna/solarium/Solarium.Kahuna.dll \
              --storage solarium --storage-path /var/lib/kahuna/data \
              --wal-storage solarium --wal-path /var/lib/kahuna/wal
```

Every node of a cluster loads the same artifact. An embedded node registers the providers instead:

```csharp
options.StorageProviders.Register(new SolariumPersistenceBackendProvider());
options.StorageProviders.Register(new SolariumWalProvider());
```

`--extension-option solarium.environment=io_uring` opens the WAL and the store on Solarium's io_uring storage
environment (Linux only; `EmbeddedKahunaOptions.ExtensionOptions` in code). `default`, or no setting, keeps the
default environment, and an unknown `solarium.` setting stops the node at startup.

The Raft log keeps 8 MiB of zeros ahead of its records, so that the flush of a synced write commits no file system
metadata. This helps most on a file system that writes in place, such as ext4.
`--extension-option solarium.wal-fill-ahead-mb` sets another size, and 0 turns the zeros off.

`--storage-compaction-rate-mbps` paces the store's flush and compaction writes with a Solarium `RateLimiter`
and runs `max(2, CPUs / 2)` compactions at once; `--storage-max-background-compactions` sets that count. With
neither, the store runs one compaction at a time, unpaced. Choose a rate of about a third to half of what the
disk commits in synced writes.

`--storage-shared-cache-mb` gives the WAL and the store one cache for their tables' index and filter blocks,
and `--storage-shared-memtable-budget-mb` one `WriteBufferManager` for their memtables, charged into the cache
when both are set. 0, the default for each, keeps them apart. Size the budget above 256 MiB, two of the WAL's
shard memtables, or the WAL warns at open.

It needs Kahuna 1.22.1 or later: 1.13.4 brought the public storage contract (`IPersistenceBackend`,
`IPersistenceBackendProvider`, `IWalProvider`), 1.14.1 the two compaction settings, 1.14.2 the shared
cache and memtable budget, 1.14.4 the `--extension-option` settings, 1.15.3 the storage-damage contract,
1.15.4 Kommander 1.13.2, 1.16.4 the count of deleted keys the revision prune releases, 1.19.3
Kommander 1.16 and the removal of the durability floors at a restore, 1.21.4 Kommander 1.16.14 (a last
checkpoint only over committed entries), the node clock and the counters of the heads that a scan passed, and 1.22.1
Kommander 1.17.2 (a limit on how far a received timestamp moves the clock of a node). The server's `Kahuna.Core` must
be at least the version this package references.

The store implements Kahuna's storage-damage contract, as the RocksDB backend does. Damage to its files
(`SolariumException.IsCorruption`) fail-stops it: every later operation throws `StorageCorruptionException`,
which Kahuna answers with `StorageCorrupt`, the store never reopens, and `GetFailStopReason` names the damage.
It keeps the durability floors it is given (`KeepsDurabilityFloors`), and stamps itself with the node's
identity, so Kahuna refuses a store stamped by another node and reports a wiped one.

The tables keep their index and filter blocks in a 256 MiB cache that every store of the process shares unless
the node shares one with its WAL, as the RocksDB backend's block cache, enough for about 12 GB of tables (6 GB
with LZ4); data blocks are not cached. RocksDB tuning (direct reads, statistics, the shared block cache) does
not apply, a checkpoint holds no WAL, and the as-of trim of a checkpoint is not rate limited. No compaction
starts from deletes, so on a store with no other writes, a deleted key space that the prune released does not
give back its disk space until writes push the deletes down.
