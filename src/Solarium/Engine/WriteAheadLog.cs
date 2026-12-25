using System.Buffers;
using System.IO.Hashing;
using Solarium.Storage;
using static System.Buffers.Binary.BinaryPrimitives;

namespace Solarium.Engine;

/// <summary>
/// The write-ahead log of a database, shared by all its column families. One record holds one
/// whole <see cref="WriteBatch"/>, so a batch is replayed all together or not at all.
/// </summary>
/// <remarks>
/// File and record layout, little-endian:
/// <code>
///   file      = [u32 magic "SWAL"][u32 version = 2][record]...[zeros]
///   record    = [u32 payload length][u32 CRC-32 of payload][payload]
///   payload   = [u64 first sequence number][u64 durable offset][u32 operation count][operation]...
///   operation = [u8 kind][u32 column family id][u32 key length][key]                       delete
///             | [u8 kind][u32 column family id][u32 key length][key][u32 value length][value]  put, delete range
/// </code>
/// Operation i of a batch has sequence number <c>first + i</c>. The durable offset is the length of
/// the file that a completed flush had made durable when the record was appended, so a record after
/// damage tells whether the damaged bytes had been flushed. A file of version 1, written before the
/// header existed, starts with its first record, and its payload has no durable offset.
/// <para>
/// Zeros after the last record are not part of the log. A log that is filled ahead (<see cref="Fill"/>)
/// has them while it is the current one, and after a crash; <see cref="Finish"/> cuts them. The length of
/// a record is never 0, so replay ends at them as at any torn tail.
/// </para>
/// </remarks>
internal sealed class WriteAheadLog : IDisposable
{
    private const int HeaderSize = 8;
    private const int FileHeaderSize = 8;
    private const uint Magic = 0x4C415753;   // "SWAL": as a version 1 record length it exceeds MaxPayload
    private const int Version = 2;
    private const int MaxPayload = 256 * 1024 * 1024;
    private const int MinOperationSize = 9;   // a delete of an empty key: kind, family id, key length

    private readonly IStorageFile _file;
    private readonly int _version;
    private long _end;       // written by the appending thread only
    private long _durable;   // raised by any thread that flushed the file

    // The zeros after the last record; see Fill. The filling thread writes them through a handle of its
    // own. Linux reports a failed writeback once to each open handle, at its next flush: with one handle
    // for both threads, a flush of the filling thread could take the report of a record that was lost, and
    // the flush of the write that waits for that record would succeed.
    private readonly IStorageFile? _fillFile;   // null: the log is never filled
    private readonly object _fillLock = new();
    private long _reserved;                     // under _fillLock: the end of the newest append, begun or done; zeros go only after it
    private long _filled;                       // written under _fillLock: the end of the zeros written
    private long _zeroWrite = long.MaxValue;    // under _fillLock: the offset of the zero write in flight; MaxValue: none
    private bool _filling;                      // under _fillLock: the filling thread is in Fill
    private bool _fillEnded;                    // written under _fillLock: Fill writes nothing more
    private Exception? _fillFlushFailure;       // written under _fillLock, read once the filling ended

    private WriteAheadLog(IStorageFile file, int version, long end, long durable, IStorageFile? fillFile = null)
    {
        _file = file;
        _version = version;
        _end = end;
        _durable = durable;
        _fillFile = fillFile;
        _reserved = end;
        _filled = end;
    }

    /// <summary>
    /// Bytes of the file up to the end of its last intact record: the amount of log in it. The file itself
    /// is longer while zeros follow the records.
    /// </summary>
    public long Length => Volatile.Read(ref _end);

    /// <summary>The length of the file that a completed flush made durable, for <see cref="CopyRecord"/>.</summary>
    public long DurableLength => Volatile.Read(ref _durable);

    /// <summary>
    /// Start a log in <paramref name="file"/>, which must be empty: its header is written and flushed
    /// before any record, so a crash never leaves a record without it.
    /// </summary>
    /// <param name="file">The file, which the log owns from here on.</param>
    /// <param name="fillFile">
    /// A second handle of the same file, which the log owns too, for <see cref="Fill"/>. Null: the log is
    /// never filled, and the file grows with each append.
    /// </param>
    public static WriteAheadLog Create(IStorageFile file, IStorageFile? fillFile = null)
    {
        Span<byte> header = stackalloc byte[FileHeaderSize];
        WriteUInt32LittleEndian(header, Magic);
        WriteInt32LittleEndian(header[4..], Version);
        file.Write(header, 0);
        file.Flush();
        return new WriteAheadLog(file, Version, FileHeaderSize, FileHeaderSize, fillFile);
    }

    /// <summary>
    /// Replay every intact batch, in order, through <paramref name="replay"/>, and cut off what a
    /// crash left after the last one. Damage that a crash cannot leave fails the open instead of
    /// dropping the data after it.
    /// </summary>
    /// <remarks>
    /// A process crash can only cut the last write short. A power loss can also lose any part of
    /// what was written after the last flush, out of order, and leave intact records after the
    /// damage. So in a version 2 file, damage is cut off with everything after it unless an intact
    /// record after it shows, by its durable offset, that the damaged bytes had been flushed: then
    /// no crash explains it, and the open fails. A version 1 file has no durable offsets; any
    /// damage with data after it fails the open, unless the rest is the end of a record or zeros.
    /// </remarks>
    /// <param name="tolerateTornTail">
    /// False for a WAL file that is not the newest: it was flushed before the next file started, so
    /// a crash cannot damage it, and any damage fails the open.
    /// </param>
    /// <param name="replayed">
    /// Called after the last intact batch and before anything is cut off, so that the caller can throw
    /// when the log ends too early and leave the file as it is. Null: no check.
    /// </param>
    public static WriteAheadLog Open(IStorageFile file, Action<long, List<WalOperation>> replay, bool tolerateTornTail = true, Action? replayed = null)
    {
        long fileLength = file.GetLength();
        int version = ReadVersion(file, fileLength);
        long first = version == Version ? Math.Min(FileHeaderSize, fileLength) : 0;
        byte[] buffer = new byte[1 << 20];
        long bufferOffset = first;   // file offset of buffer[0]
        int start = 0;               // first unparsed byte in buffer
        int filled = file.Read(buffer, first);
        bool endOfFile = filled == 0;
        long lastSequence = 0;

        while (true)
        {
            long recordOffset = bufferOffset + start;
            ParseResult result = TryParse(buffer.AsSpan(start, filled - start), version, out int size, out ReadOnlySpan<byte> payload);

            if (result == ParseResult.Record)
            {
                (long firstSequence, _, List<WalOperation> operations) = DecodeBatch(payload, version, recordOffset);
                replay(firstSequence, operations);
                lastSequence = firstSequence + operations.Count - 1;
                start += size;
                continue;
            }

            // A record that reaches past the end of the file is torn: the buffer does not grow for it, so a damaged
            // length cannot cost an allocation that the bytes of the file do not back.
            if (result == ParseResult.NeedMore && !endOfFile && recordOffset + size <= fileLength)
            {
                // Move the partial record to the front, grow the buffer if it cannot fit, read more.
                int partial = filled - start;
                if (size > buffer.Length)
                {
                    byte[] larger = new byte[size];
                    buffer.AsSpan(start, partial).CopyTo(larger);
                    buffer = larger;
                }
                else
                    buffer.AsSpan(start, partial).CopyTo(buffer);

                bufferOffset += start;
                start = 0;
                filled = partial;

                int read = file.Read(buffer.AsSpan(filled), bufferOffset + filled);
                endOfFile = read == 0;
                filled += read;
                continue;
            }

            bool cleanEnd = result == ParseResult.NeedMore && recordOffset == fileLength;
            if (!cleanEnd)
            {
                if (!tolerateTornTail)
                    throw SolariumException.Corruption(
                        $"The WAL is corrupt at offset {recordOffset}, in a file that a newer WAL file follows. " +
                        "That file was flushed before the next one started, so this is not the result of a crash.");

                if (version == Version)
                {
                    long proof = DurableOffsetAfter(file, recordOffset, fileLength, lastSequence);
                    if (proof >= 0)
                        throw SolariumException.Corruption(
                            $"The WAL is corrupt at offset {recordOffset}, which the intact record at offset {proof} shows had been flushed. " +
                            "No crash explains this; the database refuses to open rather than drop the data after it.");
                }
                else if (!IsTornTail(file, result, recordOffset, size, fileLength))
                    throw SolariumException.Corruption(
                        $"The WAL is corrupt at offset {recordOffset}, with intact data after it, so the database refuses to open rather than drop that data. " +
                        "This file was written before WAL records said what was flushed: a power loss can leave this when the device wrote the unsynced end out of order, " +
                        "but so can damage to flushed data.");
            }

            replayed?.Invoke();
            if (fileLength > recordOffset)
            {
                file.SetLength(recordOffset);
                file.Flush();
            }

            return new WriteAheadLog(file, version, recordOffset, recordOffset);
        }
    }

    /// <summary>
    /// The length of the record that holds <paramref name="operations"/>, for
    /// <see cref="EncodeRecord"/>. Called before a batch joins a write group, so an oversized batch
    /// fails alone.
    /// </summary>
    /// <exception cref="ArgumentException">The operations do not fit in one record.</exception>
    public static int CheckSize(List<BatchOperation> operations)
    {
        long payloadLength = BatchHeaderSize(Version);
        foreach (BatchOperation operation in operations)
            payloadLength += OperationSize(operation.Kind, operation.Key, operation.Value);

        if (payloadLength > MaxPayload)
            throw new ArgumentException($"A write batch is limited to {MaxPayload} bytes of encoded operations; this one has {payloadLength}.");

        return HeaderSize + (int)payloadLength;
    }

    /// <summary>
    /// Encode <paramref name="operations"/> into <paramref name="record"/>, which is exactly
    /// <see cref="CheckSize"/> bytes long, all but the first sequence number, the durable offset and
    /// the CRC: the writer of a batch encodes it before it joins a write group, and the group's
    /// leader completes it in <see cref="CopyRecord"/>. An operation with no family is in
    /// <paramref name="defaultFamilyId"/>.
    /// </summary>
    public static void EncodeRecord(Span<byte> record, List<BatchOperation> operations, int defaultFamilyId)
    {
        Span<byte> payload = record[HeaderSize..];
        WriteUInt32LittleEndian(record, (uint)payload.Length);
        WriteInt32LittleEndian(payload[16..], operations.Count);

        int position = BatchHeaderSize(Version);
        foreach (BatchOperation operation in operations)
            position = WriteOperation(payload, position, operation.Kind, operation.Family?.Id ?? defaultFamilyId, operation.Key, operation.Value);
    }

    /// <summary>
    /// Append a copy of a record of <see cref="EncodeRecord"/> to <paramref name="output"/>, with
    /// <paramref name="firstSequence"/>, the log's <paramref name="durableOffset"/> (its
    /// <see cref="DurableLength"/>), and the CRC of its payload. <paramref name="record"/> is not
    /// changed, so it can belong to another writer.
    /// </summary>
    public static void CopyRecord(IBufferWriter<byte> output, ReadOnlySpan<byte> record, long firstSequence, long durableOffset)
    {
        Span<byte> copy = output.GetSpan(record.Length)[..record.Length];
        record.CopyTo(copy);
        CompleteRecord(copy, firstSequence, durableOffset);
        output.Advance(record.Length);
    }

    /// <summary>
    /// Complete a record of <see cref="EncodeRecord"/> in place, as <see cref="CopyRecord"/> completes
    /// its copy: with <paramref name="firstSequence"/>, the log's <paramref name="durableOffset"/>, and
    /// the CRC of its payload. Only for a record that nothing else reads.
    /// </summary>
    public static void CompleteRecord(Span<byte> record, long firstSequence, long durableOffset)
    {
        Span<byte> payload = record[HeaderSize..];
        WriteInt64LittleEndian(payload, firstSequence);
        WriteInt64LittleEndian(payload[8..], durableOffset);
        WriteUInt32LittleEndian(record[4..], Crc32.HashToUInt32(payload));
    }

    /// <summary>
    /// Encode one whole batch record from operations that already name their family by id, as a
    /// test that writes a WAL by hand has them: of <paramref name="version"/> 2 with
    /// <paramref name="durableOffset"/>, or of version 1, which has none. The engine encodes with
    /// <see cref="EncodeRecord"/> and <see cref="CopyRecord"/>.
    /// </summary>
    public static void EncodeBatch(IBufferWriter<byte> output, long firstSequence, List<WalOperation> operations, int version = Version, long durableOffset = 0)
    {
        long payloadLength = BatchHeaderSize(version);
        foreach (WalOperation operation in operations)
            payloadLength += OperationSize(operation.Kind, operation.Key, operation.Value);

        int recordLength = HeaderSize + (int)payloadLength;
        Span<byte> record = output.GetSpan(recordLength)[..recordLength];
        Span<byte> payload = record[HeaderSize..];

        WriteInt64LittleEndian(payload, firstSequence);
        if (version == Version)
            WriteInt64LittleEndian(payload[8..], durableOffset);

        WriteInt32LittleEndian(payload[(BatchHeaderSize(version) - 4)..], operations.Count);
        int position = BatchHeaderSize(version);

        foreach (WalOperation operation in operations)
            position = WriteOperation(payload, position, operation.Kind, operation.FamilyId, operation.Key, operation.Value);

        WriteUInt32LittleEndian(record, (uint)payloadLength);
        WriteUInt32LittleEndian(record[4..], Crc32.HashToUInt32(payload));
        output.Advance(recordLength);
    }

    /// <summary>Make every append so far durable.</summary>
    public void Flush()
    {
        long end = Length;
        _file.Flush();
        NoteDurable(end);
    }

    /// <summary>
    /// Record that a flush through another handle of the file, which started after the first
    /// <paramref name="length"/> bytes were written, made them durable. Any thread.
    /// </summary>
    public void NoteDurable(long length)
    {
        long seen = Volatile.Read(ref _durable);
        while (length > seen)
        {
            long prior = Interlocked.CompareExchange(ref _durable, length, seen);
            if (prior == seen)
                return;

            seen = prior;
        }
    }

    /// <summary>
    /// Write <paramref name="records"/> after the last record; flush them when <paramref name="sync"/>
    /// is set. One thread at a time, on a log from <see cref="Create"/>. Waits for a zero write of
    /// <see cref="Fill"/> only when it is in flight where the records go.
    /// </summary>
    public void Append(ReadOnlySpan<byte> records, bool sync)
    {
        if (_version != Version)
            throw new InvalidOperationException("A WAL file of an older version is only replayed, never appended to.");

        long end = _end + records.Length;
        if (_fillFile is not null)
            ReserveForAppend(end);

        _file.Write(records, _end);
        if (sync)
        {
            _file.Flush();
            NoteDurable(end);
        }

        Volatile.Write(ref _end, end);
    }

    /// <summary>
    /// End the log: cut the zeros after the last record, and make the records and the cut durable. The file
    /// then holds its records alone, as a file that a newer one follows must. The log takes no append and no
    /// fill after it. The caller is the appending thread, or has stopped it.
    /// </summary>
    /// <exception cref="IOException">The cut or the flush failed, or a flush of <see cref="Fill"/> had failed.</exception>
    public void Finish()
    {
        EndFill();
        if (_fillFile is not null)
        {
            // Not every system reports a failed writeback to each handle, so a flush here could succeed over it.
            if (_fillFlushFailure is not null)
                throw new IOException("A flush of the WAL file had failed while zeros were written after its records.", _fillFlushFailure);

            // The file's own length: a zero write that failed can have left some of its zeros.
            if (_file.GetLength() > Length)
                _file.SetLength(Length);
        }

        Flush();
    }

    /// <summary>Closes the log file, once the filling thread is out of it.</summary>
    public void Dispose()
    {
        EndFill();
        _fillFile?.Dispose();
        _file.Dispose();
    }

    // ── Zeros ahead of the records ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Whether less than half of <paramref name="ahead"/> bytes of zeros are left after the last record, so
    /// that a <see cref="Fill"/> writes a large part at once. False on a log that is not filled, or no more.
    /// Any thread.
    /// </summary>
    public bool WantsFill(long ahead)
    {
        return _fillFile is not null && !Volatile.Read(ref _fillEnded) && Volatile.Read(ref _filled) - Length < ahead / 2;
    }

    /// <summary>
    /// Write zeros after the last record, until <paramref name="ahead"/> bytes of them follow it, and flush
    /// them. A record that then goes over them changes neither the file's length nor its blocks, so its flush
    /// is a write of the data alone, with no commit of the file system's journal. They are written, and not
    /// only allocated: a file system marks an allocated block as unwritten, and the first write to it changes
    /// that mark, which is metadata again.
    /// </summary>
    /// <remarks>
    /// One thread at a time, any thread, while another one appends. The zeros never touch a record: each
    /// write starts after the newest append, and an append that reaches a zero write in flight waits for it
    /// (<see cref="Append"/>). A failed write of zeros, such as on a full disk, ends the filling of this log
    /// and nothing else: the file grows with its appends again, and an append that finds no space fails on
    /// its own.
    /// </remarks>
    /// <param name="ahead">The bytes of zeros to have after the last record.</param>
    /// <param name="zeros">The bytes of one write, all zeros. An append may wait for one such write.</param>
    /// <returns>The bytes of zeros written, and whether a write of them failed.</returns>
    /// <exception cref="IOException">
    /// The flush failed. It covers records too, so the state of the file is unknown, as after a failed
    /// <see cref="Flush"/>.
    /// </exception>
    public (long Written, bool Failed) Fill(long ahead, byte[] zeros)
    {
        lock (_fillLock)
        {
            if (_fillFile is null || _fillEnded)
                return (0, false);

            _filling = true;
        }

        try
        {
            long target = Length + ahead;
            long written = 0;
            while (NextZeros(target, zeros.Length, out long from, out int count))
            {
                if (!WriteZeros(zeros.AsSpan(0, count), from))
                    return (written, true);

                written += count;
            }

            // A log that ended meanwhile is flushed by what ended it, or is closing after a failure.
            if (written > 0 && !Volatile.Read(ref _fillEnded))
                FlushZeros();

            return (written, false);
        }
        finally
        {
            lock (_fillLock)
            {
                _filling = false;
                Monitor.PulseAll(_fillLock);
            }
        }
    }

    // The next write of zeros up to target, now in flight: after the zeros written and after the newest
    // append, which can have gone past them. It ends at a multiple of size, so the ones after it cover whole
    // pages. False when the zeros reach the target or the filling ended.
    private bool NextZeros(long target, int size, out long from, out int count)
    {
        lock (_fillLock)
        {
            from = Math.Max(_filled, _reserved);
            count = (int)Math.Clamp(target - from, 0, size - (from % size));
            if (_fillEnded || count == 0)
                return false;

            _zeroWrite = from;
            return true;
        }
    }

    // The write that NextZeros put in flight. False when it failed: some of its zeros can be in the file,
    // where a record overwrites them or Finish cuts them, and the log is filled no more.
    private bool WriteZeros(ReadOnlySpan<byte> zeros, long from)
    {
        bool done = false;
        try
        {
            _fillFile!.Write(zeros, from);
            done = true;
        }
        catch (Exception)
        {
            // No record is lost with it: the caller counts it, and an append reports a disk that is full.
        }

        lock (_fillLock)
        {
            if (done)
                Volatile.Write(ref _filled, from + zeros.Length);
            else
                Volatile.Write(ref _fillEnded, true);

            _zeroWrite = long.MaxValue;
            Monitor.PulseAll(_fillLock);
        }

        return done;
    }

    // Make the zeros durable, and with them every record appended before.
    private void FlushZeros()
    {
        long end = Length;
        try
        {
            _fillFile!.Flush();
        }
        catch (Exception e)
        {
            lock (_fillLock)
            {
                _fillFlushFailure = e;
                Volatile.Write(ref _fillEnded, true);
            }

            throw;
        }

        NoteDurable(end);
    }

    // Before an append writes up to end: no zero write starts before end any more, and the one in flight
    // there, if any, is done. So the zeros come before the records in the file, never over them.
    private void ReserveForAppend(long end)
    {
        lock (_fillLock)
        {
            _reserved = end;
            while (_zeroWrite < end)
                Monitor.Wait(_fillLock);
        }
    }

    // Returns once the filling thread is out of Fill, and it writes no zeros after that.
    private void EndFill()
    {
        if (_fillFile is null)
            return;

        lock (_fillLock)
        {
            Volatile.Write(ref _fillEnded, true);
            while (_filling)
                Monitor.Wait(_fillLock);
        }
    }

    // The fields before the first operation: the first sequence number, the durable offset (version
    // 2), and the operation count.
    private static int BatchHeaderSize(int version) => version == Version ? 20 : 12;

    // 2 for a file that starts with the header, 1 for one written before it existed. An empty file,
    // or one cut short before its header was flushed, holds no record of either.
    private static int ReadVersion(IStorageFile file, long fileLength)
    {
        if (fileLength < FileHeaderSize)
            return Version;

        Span<byte> header = stackalloc byte[FileHeaderSize];
        if (ReadFully(file, header, 0) == FileHeaderSize && ReadUInt32LittleEndian(header) == Magic)
        {
            int version = ReadInt32LittleEndian(header[4..]);
            return version == Version
                ? version
                : throw new SolariumException($"The WAL file has version {version}; this version of Solarium reads {Version} and 1.");
        }

        // The header is flushed before any record is written, so a file whose first bytes are zeros
        // was cut short at its creation.
        return header.ContainsAnyExcept((byte)0) ? 1 : Version;
    }

    private static long OperationSize(OperationKind kind, byte[] key, byte[]? value)
    {
        return 9 + key.Length + (kind == OperationKind.Delete ? 0 : 4 + value!.Length);
    }

    private static int WriteOperation(Span<byte> payload, int position, OperationKind kind, int familyId, byte[] key, byte[]? value)
    {
        payload[position] = (byte)kind;
        WriteInt32LittleEndian(payload[(position + 1)..], familyId);
        position = WriteBytes(payload, position + 5, key);

        if (kind != OperationKind.Delete)
            position = WriteBytes(payload, position, value!);
        return position;
    }

    private static int WriteBytes(Span<byte> destination, int position, byte[] bytes)
    {
        WriteInt32LittleEndian(destination[position..], bytes.Length);
        bytes.CopyTo(destination[(position + 4)..]);
        return position + 4 + bytes.Length;
    }

    private enum ParseResult { Record, NeedMore, BadLength, BadChecksum }

    // On NeedMore and BadChecksum, size is the byte count of the whole record.
    private static ParseResult TryParse(ReadOnlySpan<byte> data, int version, out int size, out ReadOnlySpan<byte> payload)
    {
        payload = default;
        size = HeaderSize;

        if (data.Length < HeaderSize)
            return ParseResult.NeedMore;

        uint payloadLength = ReadUInt32LittleEndian(data);
        if (payloadLength < BatchHeaderSize(version) || payloadLength > MaxPayload)
            return ParseResult.BadLength;

        size = HeaderSize + (int)payloadLength;
        if (data.Length < size)
            return ParseResult.NeedMore;

        payload = data.Slice(HeaderSize, (int)payloadLength);
        return Crc32.HashToUInt32(payload) == ReadUInt32LittleEndian(data[4..]) ? ParseResult.Record : ParseResult.BadChecksum;
    }

    // The checksum matched, so a payload that does not decode is a bug or a format mismatch.
    private static (long FirstSequence, long DurableOffset, List<WalOperation> Operations) DecodeBatch(ReadOnlySpan<byte> payload, int version, long recordOffset)
    {
        try
        {
            long firstSequence = ReadInt64LittleEndian(payload);
            long durableOffset = version == Version ? ReadInt64LittleEndian(payload[8..]) : 0;
            int position = BatchHeaderSize(version);
            int count = ReadInt32LittleEndian(payload[(position - 4)..]);
            if (count < 0 || count > (payload.Length - position) / MinOperationSize)
                throw new InvalidDataException($"an operation count of {count} does not fit in the record");

            List<WalOperation> operations = new(count);

            for (int i = 0; i < count; i++)
            {
                // The count check bounds the operations by their minimum size, not by the lengths
                // of the ones before, so each one's fixed fields are checked against what is left.
                if (payload.Length - position < 5)
                    throw new InvalidDataException($"operation {i} of {count} starts at {position}, past the end of the {payload.Length}-byte payload");

                OperationKind kind = (OperationKind)payload[position];
                int familyId = ReadInt32LittleEndian(payload[(position + 1)..]);
                byte[] key = ReadBytes(payload, ref position, position + 5);
                byte[]? value = kind == OperationKind.Delete ? null : ReadBytes(payload, ref position, position);

                if (kind is not (OperationKind.Put or OperationKind.Delete or OperationKind.DeleteRange))
                    throw new InvalidDataException($"unknown operation kind {(byte)kind}");

                operations.Add(new WalOperation(kind, familyId, key, value));
            }

            if (position != payload.Length)
                throw new InvalidDataException("trailing bytes after the last operation");

            return (firstSequence, durableOffset, operations);
        }
        catch (Exception e) when (e is InvalidDataException or ArgumentOutOfRangeException)
        {
            throw SolariumException.Corruption($"The WAL record at offset {recordOffset} has a valid checksum but does not decode: {e.Message}", e);
        }
    }

    private static byte[] ReadBytes(ReadOnlySpan<byte> payload, ref int position, int lengthAt)
    {
        int length = ReadInt32LittleEndian(payload[lengthAt..]);
        byte[] bytes = payload.Slice(lengthAt + 4, length).ToArray();
        position = lengthAt + 4 + length;
        return bytes;
    }

    // Version 1: damage that a crash can leave is the end of the last record or zeros to the end.
    private static bool IsTornTail(IStorageFile file, ParseResult result, long recordOffset, int size, long fileLength)
    {
        return result switch
        {
            ParseResult.NeedMore => true,                                       // cut short by the end of the file
            ParseResult.BadChecksum => recordOffset + size >= fileLength,       // the last record
            _ => IsZeroToEnd(file, recordOffset, fileLength),                   // a file extended with zeros
        };
    }

    // Version 2: the offset of an intact record after the damage at damaged whose durable offset is
    // past it, which proves the damaged bytes had been flushed; or -1 when there is none. Records
    // start anywhere, so every offset is tried; a candidate must be a later batch, with a durable
    // offset between the damage and its own start, before its checksum is computed.
    //
    // Candidates can overlap, so a file with one every few bytes would make the checksums cost the square of its
    // length. The records of a real file do not overlap, and their checksums cost no more than the bytes after the
    // damage. So the scan checks at most four times those bytes and 64 MiB more, and counts each candidate as one
    // read at least. Past that, it cannot tell whether the damage had been flushed, and the open fails rather than
    // drop the data after it.
    private static long DurableOffsetAfter(IStorageFile file, long damaged, long fileLength, long lastSequence)
    {
        const int Window = 1 << 20;
        const int ReadCost = 4096;
        int prefix = HeaderSize + BatchHeaderSize(Version);
        long budget = (4 * (fileLength - damaged)) + (64 << 20);
        byte[] chunk = new byte[Window + prefix];
        byte[]? payload = null;   // a candidate's payload, a window at a time
        Crc32 crc = new();
        for (long chunkOffset = damaged + 1; chunkOffset + prefix <= fileLength; chunkOffset += Window)
        {
            int read = ReadFully(file, chunk.AsSpan(0, (int)Math.Min(chunk.Length, fileLength - chunkOffset)), chunkOffset);
            for (int i = 0; i + prefix <= read && i < Window; i++)
            {
                long offset = chunkOffset + i;
                ReadOnlySpan<byte> candidate = chunk.AsSpan(i);
                uint payloadLength = ReadUInt32LittleEndian(candidate);
                if (payloadLength < BatchHeaderSize(Version) || payloadLength > MaxPayload || offset + HeaderSize + payloadLength > fileLength)
                    continue;

                long firstSequence = ReadInt64LittleEndian(candidate[HeaderSize..]);
                long durableOffset = ReadInt64LittleEndian(candidate[(HeaderSize + 8)..]);
                if (firstSequence <= lastSequence || durableOffset <= damaged || durableOffset > offset)
                    continue;

                budget -= Math.Max(payloadLength, ReadCost);
                if (budget < 0)
                    throw SolariumException.Corruption(
                        $"The WAL is corrupt at offset {damaged}, and the {fileLength - damaged} bytes after it hold more records with bad checksums than a crash leaves, " +
                        "too many to check for an intact one that shows the damage had been flushed. The database refuses to open rather than drop the data after it.");

                payload ??= new byte[Window];
                if (HasChecksum(file, offset + HeaderSize, payloadLength, ReadUInt32LittleEndian(candidate[4..]), payload, crc))
                    return offset;
            }
        }

        return -1;
    }

    // Whether the length bytes of the file at offset are all there and have the CRC-32 checksum, read a buffer at a
    // time, so a candidate's payload costs no array of its own length.
    private static bool HasChecksum(IStorageFile file, long offset, long length, uint checksum, byte[] buffer, Crc32 crc)
    {
        crc.Reset();
        while (length > 0)
        {
            int read = file.Read(buffer.AsSpan(0, (int)Math.Min(buffer.Length, length)), offset);
            if (read == 0)
                return false;

            crc.Append(buffer.AsSpan(0, read));
            offset += read;
            length -= read;
        }

        return crc.GetCurrentHashAsUInt32() == checksum;
    }

    private static int ReadFully(IStorageFile file, Span<byte> buffer, long offset)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int read = file.Read(buffer[total..], offset + total);
            if (read == 0)
                break;

            total += read;
        }

        return total;
    }

    private static bool IsZeroToEnd(IStorageFile file, long offset, long fileLength)
    {
        Span<byte> chunk = new byte[64 * 1024];
        while (offset < fileLength)
        {
            int read = file.Read(chunk, offset);
            if (read == 0)
                return true;

            if (chunk[..read].ContainsAnyExcept((byte)0))
                return false;

            offset += read;
        }

        return true;
    }
}
