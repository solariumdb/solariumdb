using Kommander;
using Kommander.Tests.WAL;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;

namespace Solarium.Kommander.Tests;

/// <summary>Runs Kommander's shared <see cref="IWAL"/> conformance suite against <see cref="SolariumWAL"/>.</summary>
public sealed class SolariumWalConformanceTests : WalConformanceTests
{
    // One pass advances the compaction floor over every row below the checkpoint, as RocksDbWAL does.
    protected override bool CapBoundsRemoval => false;

    // The suite deletes the directory after the test closed the WAL; the cleanup runs while it is still open.
    protected override IWAL CreateWal(out Action cleanup)
    {
        cleanup = static () => { };
        return new SolariumWAL(CreateTempDirectory("solarium-kommander"), "wal", NullLogger<IRaft>.Instance, syncWrites: false);
    }
}
