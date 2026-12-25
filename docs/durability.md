# Durability and recovery

## What a write survives

| Write | Process crash | Power loss |
| --- | --- | --- |
| Synced (`WriteOptions.Sync`) | Yes | Yes, once `Write` returns |
| Unsynced | Yes | Only after a clean close: `Dispose` flushes the current WAL file |

After a WAL, flush or compaction failure, writes fail until you reopen the database. A failed append leaves the WAL tail unknown. Reads continue.

## WAL files

A new WAL file starts at the first write group after a memtable switch. The old file is flushed first, which means that only the newest file can have a torn tail.

At open, the WAL files are replayed in order, and entries that an SSTable already has are skipped. A memtable that fills during the replay is written as a level 0 table immediately, so the WAL files do not need to fit in memory. The manifest is saved at the end of the open and records those tables. Then a new WAL file starts.

All integers are little-endian, and each batch is one record.

```
file      = [u32 magic "SWAL"][u32 version = 2][record]...[zeros]
record    = [u32 payload length][u32 CRC-32 of payload][payload]
payload   = [u64 first sequence number][u64 durable offset][u32 operation count][operation]...
operation = [u8 kind = 2][u32 family id][u32 key length][key]                          delete
          | [u8 kind = 1 or 3][u32 family id][u32 key length][key][u32 length][bytes]  put, delete range (bytes = end key)
```

The durable offset is how much of the file a completed flush had made durable when the record was appended. A synced group raises it for the records that follow, and so does the WAL flush before a memtable flush. The header is written and flushed when the file is created, before any record.

The zeros are not part of the log. Only the newest file can have them, while it is open or after a crash, with the option in the next section. The length of a record is never 0, so replay ends at the zeros.

A version 1 file, from format 2, has neither a header nor durable offsets. These files can be replayed.

### Zeros ahead of the records

An append usually changes the length of the WAL file and allocates blocks. The flush after it must then also commit the journal of the file system. `DbOptions.WalFillAheadBytes` avoids this commit. A thread of the database writes zeros after the last record and flushes them, and the next records go over them. The option is off by default for a `SolariumDb`, and on for the synced writes of a `SolariumWAL` (see [kommander.md](kommander.md#options)).

- **When.** A synced append asks for zeros when less than half of `WalFillAheadBytes` is left. A database without synced writes never writes zeros.
- **Why zeros.** An allocated block that was never written is marked as unwritten. The first write to it changes that mark, which is again metadata.
- **Order.** The zeros go only after the newest append. An append waits for a write of zeros only if that write is in flight at the place where the append goes. Such a write has at most 256 KiB.
- **End of a file.** A rotation cuts the zeros and flushes the old file before the next file starts. An older file thus has records only, and any damage at its end still fails the open. `Dispose` also cuts the zeros.
- **After a crash.** The newest file can have zeros after its last record. The open cuts them with the same rules as a torn tail. An older version of Solarium can open such a file too.
- **Failed write.** If a write of zeros fails, for example because the disk is full, that file gets no more zeros, and writes continue. The next WAL file gets zeros again.
- **Failed flush.** The flush of the zeros covers records too. If it fails, writes fail until you reopen the database, as after each failed WAL flush. The thread has its own handle of the file. Linux reports a failed writeback once to each handle, so the flush of a synced write gets its own report.

What a write survives does not change: a synced write returns after the flush of its record.

## Recovery after a crash

A process crash can only cut the last write short. A power loss can also lose any sector written since the last flush, in any order. The newest WAL file can therefore end with damage that has intact records after it.

Recovery cuts the newest file at its first damage, together with the bytes that follow. The open fails when there is proof that the damage did not come from a crash.

- An intact record after the damage has a durable offset past it. The damaged bytes had been flushed, and cutting them would drop data.
- The search for that record reaches its limit. It checksums at most four times the bytes after the damage plus 64 MiB. A crash does not leave that many records with bad checksums.
- An older file is damaged, the sequence numbers have a gap, or a WAL file in the manifest is missing.
- The WAL files in the manifest end before the newest sequence number of an SSTable. A flush makes all WAL records so far durable before the manifest names its table. The missing records were thus durable, and those of the other column families are in no table.
- A version 1 file has any damage with data after it, other than the end of a record or zeros.

Two cases cannot be detected if no crash caused the damage:

- The damage lies in the last synced group of the file, no record is after it, and no table was flushed after that group. The file does not show that the group was flushed, and the cut drops a synced write.
- The damage removes all the records of the only WAL file in the manifest that has any. A file without records is also what an open leaves, so the end of the WAL is not known.

`SolariumWAL` detects both cases with its sync ledger and its watermark (see [kommander.md](kommander.md#ledgers)).

In RocksDB, `TolerateCorruptedTailRecords`, which Kommander uses, fails the open after any power loss that left such a hole. `PointInTimeRecovery` drops everything after the first damage, whatever its cause.

## Damage to the SSTables

A table file is written once and flushed before the manifest names it. Damage to it is therefore always corruption. A read of the damage throws `SolariumException` with `IsCorruption` set, and the message has the file and the offset. A retry gives the same result, and the data must come from another copy.

### Checks at open

- The footer is checked by its magic number, version and CRC-32, and all blocks except the data blocks by their checksums. Each index partition is checked against its key in the top-level index.
- The table must match its manifest record: the size, the entry count, the sequence numbers and the key range. From table version 5, the table id must match too, when the manifest records one.

These checks come before the open replays the WAL or saves the manifest. If a valid table file replaced another one, the open fails and the files in the manifest are unchanged.

### Checks at each read of a data block

- The block's checksum. In table version 5 it includes the table's id and the block's offset, which detects a block copied from another place.
- The block's keys against its index entry. The last key must equal the entry, and the first key must come after the previous block. This detects a misplaced block in any table version.
- The lengths, counts and entry kinds that the read decodes.

In a version 5 table, the key check decodes the first and last entries only. The entries between them are checked when a read reaches them. In an older table, the check walks the complete block. A block in a cache passed these checks before it was cached.

A read that finds corruption fails, and other keys can be read. A compaction that finds it stops the database's writes.

For the power-loss and kill tests that check these rules, see [testing.md](testing.md).
