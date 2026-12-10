namespace Solarium;

/// <summary>
/// A counter of <see cref="Statistics"/>, as RocksDB's <c>Tickers</c>, read with
/// <see cref="Statistics.GetTickerCount"/>. <see cref="Statistics.TickerName"/> gives each one's name: RocksDB's
/// for the tickers RocksDB has, and a name with the prefix <c>solarium.</c> for the ones it does not have.
/// </summary>
/// <remarks>
/// Only the reads of <see cref="SolariumDb.Get"/>, <see cref="SolariumDb.TryGet{TResult}"/>, <c>MultiGet</c>
/// and iterators count as lookups in the block cache. Compactions also look up the data blocks they read, but do
/// not count, as they never fill the cache. A table caches its index and filter partitions when it opens, with no
/// lookup, and a lookup of a pinned or resident partition does not go to the cache: neither counts.
/// </remarks>
public enum Ticker
{
    /// <summary>
    /// <c>rocksdb.block.cache.miss</c>: the lookups in the block cache that missed, of every block kind. It is the sum of
    /// <see cref="BlockCacheIndexMiss"/>, <see cref="BlockCacheFilterMiss"/> and <see cref="BlockCacheDataMiss"/>.
    /// </summary>
    BlockCacheMiss,

    /// <summary>
    /// <c>rocksdb.block.cache.hit</c>: the lookups in the block cache that found their block, of every block kind. It
    /// is the sum of <see cref="BlockCacheIndexHit"/>, <see cref="BlockCacheFilterHit"/> and <see cref="BlockCacheDataHit"/>.
    /// </summary>
    BlockCacheHit,

    /// <summary>
    /// <c>rocksdb.block.cache.index.miss</c>: the lookups of an index partition that missed, after which the read
    /// reads the partition's index and filter blocks from the table file. A table's partitions are in the cache only
    /// with <see cref="ColumnFamilyOptions.CacheIndexAndFilterBlocks"/>, and a pinned partition is not looked up.
    /// </summary>
    BlockCacheIndexMiss,

    /// <summary><c>rocksdb.block.cache.index.hit</c>: the lookups of an index partition that found it in the block cache.</summary>
    BlockCacheIndexHit,

    /// <summary>
    /// <c>rocksdb.block.cache.filter.miss</c>: the lookups of a filter partition that missed. A partition's index and
    /// filter are one cache entry, so each lookup of the entry counts as one index lookup and one filter lookup, and
    /// this always equals <see cref="BlockCacheIndexMiss"/>. RocksDB looks the two blocks up apart.
    /// </summary>
    BlockCacheFilterMiss,

    /// <summary>
    /// <c>rocksdb.block.cache.filter.hit</c>: the lookups of a filter partition that found it in the block cache; it
    /// always equals <see cref="BlockCacheIndexHit"/> (see <see cref="BlockCacheFilterMiss"/>).
    /// </summary>
    BlockCacheFilterHit,

    /// <summary>
    /// <c>rocksdb.block.cache.data.miss</c>: the lookups of a data block that missed, after which the read reads the
    /// block from the table file. Only a table with <see cref="ColumnFamilyOptions.CacheDataBlocks"/> looks its data
    /// blocks up: without it, a read takes each data block from the file and counts in neither this nor
    /// <see cref="BlockCacheDataHit"/>, only in <see cref="DataBlockReadCount"/>.
    /// </summary>
    BlockCacheDataMiss,

    /// <summary><c>rocksdb.block.cache.data.hit</c>: the lookups of a data block that found it in the block cache.</summary>
    BlockCacheDataHit,

    /// <summary>
    /// <c>rocksdb.compact.read.bytes</c>: the bytes that compactions read from the table files they merge, the
    /// readahead included. They do not count in <see cref="DataBlockReadBytes"/>.
    /// </summary>
    CompactReadBytes,

    /// <summary>
    /// <c>solarium.data.block.read.count</c>, which RocksDB does not have: the reads of table files that
    /// <see cref="SolariumDb.Get"/>, <c>MultiGet</c>
    /// and iterators made for data blocks, whether or not they looked the block up in a cache first. A read that fills
    /// an iterator's readahead window takes several blocks and counts once. Compactions do not count here (see
    /// <see cref="CompactReadBytes"/>). It is not a count of reads from the drive: the OS page cache can answer a read
    /// of a file, and a read does not say which one answered it.
    /// </summary>
    DataBlockReadCount,

    /// <summary>
    /// <c>solarium.data.block.read.bytes</c>, which RocksDB does not have: the bytes of the reads that
    /// <see cref="DataBlockReadCount"/> counts, as the file holds them (compressed, with each block's trailer), and an
    /// iterator's readahead included.
    /// </summary>
    DataBlockReadBytes,
}
