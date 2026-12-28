//! What the metrics of the two kinds of state stores in Spark mean.

/// `name` in any case.
pub fn description(name: &str) -> Option<&'static str> {
    let known = METRICS.iter().find(|(known, _)| known.eq_ignore_ascii_case(name));
    known.map(|(_, description)| *description)
}

/// Those that keep the state in files on HDFS come first, then those of RocksDB.
const METRICS: [(&str, &str); 41] = [
    ("stateOnCurrentVersionSizeBytes", "estimated size of state only on current version"),
    ("loadedMapCacheHitCount", "count of cache hit on states cache in provider"),
    ("loadedMapCacheMissCount", "count of cache miss on states cache in provider"),
    (
        "numSnapshotsAutoRepaired",
        "number of snapshots that were automatically repaired during store load",
    ),
    ("forceSnapshotCount", "number of stores that had forced snapshot"),
    ("rocksdbGetLatency", "RocksDB: total get call latency"),
    ("rocksdbPutLatency", "RocksDB: total put call latency"),
    ("rocksdbGetCount", "RocksDB: number of get calls"),
    ("rocksdbPutCount", "RocksDB: number of put calls"),
    ("rocksdbCommitFlushLatency", "RocksDB: commit - flush time"),
    ("rocksdbCommitCompactLatency", "RocksDB: commit - compact time"),
    ("rocksdbCommitCheckpointLatency", "RocksDB: commit - checkpoint time"),
    ("rocksdbCommitFileSyncLatencyMs", "RocksDB: commit - file sync to external storage time"),
    ("rocksdbFilesCopied", "RocksDB: file manager - files copied"),
    ("rocksdbBytesCopied", "RocksDB: file manager - bytes copied"),
    ("rocksdbFilesReused", "RocksDB: file manager - files reused"),
    ("rocksdbZipFileBytesUncompressed", "RocksDB: file manager - uncompressed zip file bytes"),
    ("rocksdbChangeLogWriterCommitLatencyMs", "RocksDB: commit - changelog commit time"),
    ("rocksdbSaveZipFilesLatencyMs", "RocksDB: commit - zip files sync to external storage time"),
    (
        "rocksdbLoadFromSnapshotLatencyMs",
        "RocksDB: load from snapshot - time taken to load the store from snapshot",
    ),
    ("rocksdbLoadLatencyMs", "RocksDB: load - time taken to load the store"),
    ("rocksdbReplayChangeLogLatencyMs", "RocksDB: load - time taken to replay the change log"),
    ("rocksdbNumReplayChangelogFiles", "RocksDB: load - number of change log files replayed"),
    ("rocksdbNumLoadedFromDfs", "RocksDB: load - number of state loads from external storage"),
    (
        "rocksdbReadBlockCacheMissCount",
        "RocksDB: read - count of cache misses that required reading from local disk",
    ),
    (
        "rocksdbReadBlockCacheHitCount",
        "RocksDB: read - count of cache hits in RocksDB block cache avoiding disk read",
    ),
    (
        "rocksdbTotalBytesRead",
        "RocksDB: read - total of uncompressed bytes read (from memtables/cache/sst) from DB::Get()",
    ),
    (
        "rocksdbTotalBytesWritten",
        "RocksDB: write - total of uncompressed bytes written by DB::{Put(), Delete(), Merge(), Write()}",
    ),
    (
        "rocksdbTotalBytesReadThroughIterator",
        "RocksDB: read - total of uncompressed bytes read using an iterator",
    ),
    (
        "rocksdbWriterStallLatencyMs",
        "RocksDB: write - writer wait time for compaction or flush to finish",
    ),
    (
        "rocksdbTotalCompactionLatencyMs",
        "RocksDB: compaction - total compaction time including background",
    ),
    (
        "rocksdbTotalBytesReadByCompaction",
        "RocksDB: compaction - total bytes read by the compaction process",
    ),
    (
        "rocksdbTotalBytesWrittenByCompaction",
        "RocksDB: compaction - total bytes written by the compaction process",
    ),
    ("rocksdbTotalBytesWrittenByFlush", "RocksDB: flush - total bytes written by flush"),
    ("rocksdbPinnedBlocksMemoryUsage", "RocksDB: memory usage for pinned blocks"),
    (
        "rocksdbNumInternalColFamiliesKeys",
        "RocksDB: number of internal keys for internal column families",
    ),
    ("rocksdbNumExternalColumnFamilies", "RocksDB: number of external column families"),
    ("rocksdbNumInternalColumnFamilies", "RocksDB: number of internal column families"),
    ("rocksdbSstFileSize", "RocksDB: size of all SST files"),
    (
        "rocksdbNumSnapshotsAutoRepaired",
        "RocksDB: number of snapshots that were automatically repaired during store load",
    ),
    ("rocksdbForceSnapshotCount", "RocksDB: number of stores that had forced snapshot on commit"),
];
