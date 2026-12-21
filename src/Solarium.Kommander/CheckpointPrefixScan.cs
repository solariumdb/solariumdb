// Ported from Kommander's CheckpointPrefixScan (https://github.com/kahunakv/kommander,
// Kommander/WAL/CheckpointPrefixScan.cs at commit 1ebe7d0, unchanged at 9fb2d7c, which set 1.16.14), MIT License,
// Copyright (c) 2025 Andres Gutierrez. Kommander keeps the type internal, so SolariumWAL has its own copy.
// PassProvenRows is new: it lets SolariumWAL pass the rows that its commit frontier proved without reading them.

using Kommander.Data;
using Kommander.WAL;

namespace Solarium.Kommander;

/// <summary>
/// Decides how far <see cref="SolariumWAL"/> may raise its persisted last checkpoint, from one ascending walk
/// over the rows above the current one. It is the rule of Kommander's stores, so the stores cannot disagree
/// about what a last checkpoint certifies.
///
/// <para><b>What the last checkpoint certifies.</b> The restore jumps the commit index to it, the apply drains
/// accept an absent id below it as compacted, and compaction deletes rows below it. All of them read it as
/// "this node holds the whole prefix as committed, or compacted it". So every id below it must be present
/// <b>and resolved</b> (committed or rolled back). A follower that lost the commit marker of a row holds that
/// row as <c>Proposed</c>, and a checkpoint raised over it made the next restart skip the row for good.</para>
///
/// <para><b>Why the answer is the highest certified checkpoint and not yes or no.</b> An application that
/// commits its proposals in two phases has a prepared row in flight below almost every checkpoint. A rule that
/// only accepted or refused the newest checkpoint would refuse every one, and compaction would stop. An earlier
/// checkpoint refused for the same reason is certified by the time a later one lands, so the last checkpoint
/// follows one checkpoint behind.</para>
///
/// <para>Feed the rows in ascending id order from the id after the current last checkpoint, until
/// <see cref="Visit"/> returns false or the rows end. <see cref="PassProvenRows"/> passes a span of rows that
/// the caller proved present and resolved without reading them.</para>
/// </summary>
internal struct CheckpointPrefixScan
{
    private readonly long _certifiedThrough;

    /// <summary>Starts a walk at the id after <paramref name="currentCheckpoint"/>.</summary>
    /// <param name="currentCheckpoint">The persisted last checkpoint, or -1 when there is none.</param>
    /// <param name="certifiedThrough">
    /// The highest id that the Raft layer certified as committed whatever the stored type says (see
    /// <see cref="IWAL.CertifyResolvedThrough"/>), or -1. Such an id must still be present.
    /// </param>
    public CheckpointPrefixScan(long currentCheckpoint, long certifiedThrough)
    {
        _certifiedThrough = certifiedThrough;
        NextId = Math.Max(currentCheckpoint, 0) + 1;
    }

    /// <summary>The id the walk expects next. After a refusal, the id that stopped it.</summary>
    public long NextId { get; private set; }

    /// <summary>The highest checkpoint row with a fully resolved prefix, or -1 when the walk met none.</summary>
    public long HighestCertified { get; private set; } = -1;

    /// <summary>True when the walk stopped at a row that is present but not resolved.</summary>
    public bool StoppedAtUnresolved { get; private set; }

    /// <summary>What stopped the walk, for the log line of a withheld advance.</summary>
    public readonly string StopReason => StoppedAtUnresolved ? "is not resolved" : "is missing";

    /// <summary>
    /// Takes the next row, with the type it will have once the current batch lands. Returns false when the row
    /// ends the certified prefix: the expected id is absent, or its row is not resolved. An id below the expected
    /// one is ignored.
    /// </summary>
    public bool Visit(long id, RaftLogType type)
    {
        if (id < NextId)
            return true;

        if (id > NextId)
            return false;

        if (IsUnresolved(type) && id > _certifiedThrough)
        {
            StoppedAtUnresolved = true;
            return false;
        }

        if (type == RaftLogType.CommittedCheckpoint)
            HighestCertified = id;

        NextId++;
        return true;
    }

    /// <summary>
    /// Passes every id from <see cref="NextId"/> through <paramref name="lastId"/>, which the caller proved
    /// present and resolved, as <see cref="Visit"/> would pass them one by one. <paramref name="highestCheckpoint"/>
    /// is the highest checkpoint row among them, or any value below <see cref="NextId"/> when there is none; it
    /// must not be above <paramref name="lastId"/>.
    /// </summary>
    public void PassProvenRows(long lastId, long highestCheckpoint)
    {
        if (lastId < NextId)
            return;

        if (highestCheckpoint >= NextId)
            HighestCertified = highestCheckpoint;

        NextId = lastId + 1;
    }

    /// <summary>True for a row whose commit or rollback this store does not hold.</summary>
    public static bool IsUnresolved(RaftLogType type) =>
        type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint;

    /// <summary>
    /// True for a checkpoint row that <see cref="IWAL.InstallSnapshotBoundary"/> stamped. The imported snapshot
    /// covers its whole prefix whatever the rows below it say. It carries no timestamp, while a checkpoint that a
    /// leader proposed always carries one.
    /// </summary>
    public static bool IsInstalledBoundary(RaftLogType type, long timePhysical, uint timeCounter) =>
        type == RaftLogType.CommittedCheckpoint && timePhysical == 0 && timeCounter == 0;
}
