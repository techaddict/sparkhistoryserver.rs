//! Task column numbers. They are part of the file format, so never reuse or renumber one.

pub const TASK_ID: u32 = 1;
pub const INDEX: u32 = 2;
pub const ATTEMPT: u32 = 3;
pub const PARTITION: u32 = 4;
pub const LAUNCH: u32 = 5;
/// 0 when the task was still running at the end of the log.
pub const FINISH: u32 = 6;
/// When the driver began to fetch the result, or 0.
pub const RESULT_FETCH_START: u32 = 7;
pub const SPECULATIVE: u32 = 8;
/// 0 for tasks still running at the end of the log, and those with a negative deserialization time.
/// Spark takes both for tasks without metrics.
pub const HAS_METRICS: u32 = 9;
pub const EXECUTOR: u32 = 10;
pub const HOST: u32 = 11;
pub const LOCALITY: u32 = 12;
pub const STATUS: u32 = 13;
pub const ERROR: u32 = 14;
/// Accumulators the user named, as the REST API's JSON. Empty when there are none.
pub const ACCUMULATORS: u32 = 15;
/// Tells an empty error message from none.
pub const HAS_ERROR: u32 = 16;
/// 1 for tasks that Spark's limits would have dropped. The pages leave them out.
pub const DROPPED: u32 = 17;

/// The metric at position `m` is in column `METRICS + m`. -1 for a task still running.
pub const METRICS: u32 = 20;
pub const METRIC_COUNT: usize = 34;

/// Positions of the task metrics.
pub mod metric {
    pub const DESERIALIZE_TIME: usize = 0;
    pub const DESERIALIZE_CPU_TIME: usize = 1;
    pub const RUN_TIME: usize = 2;
    pub const CPU_TIME: usize = 3;
    pub const PEAK_MEMORY: usize = 4;
    pub const RESULT_SIZE: usize = 5;
    pub const GC_TIME: usize = 6;
    pub const SERIALIZATION_TIME: usize = 7;
    pub const MEMORY_SPILLED: usize = 8;
    pub const DISK_SPILLED: usize = 9;
    pub const INPUT_BYTES: usize = 10;
    pub const INPUT_RECORDS: usize = 11;
    pub const OUTPUT_BYTES: usize = 12;
    pub const OUTPUT_RECORDS: usize = 13;
    pub const REMOTE_BLOCKS: usize = 14;
    pub const LOCAL_BLOCKS: usize = 15;
    pub const FETCH_WAIT: usize = 16;
    pub const REMOTE_BYTES: usize = 17;
    pub const REMOTE_BYTES_TO_DISK: usize = 18;
    pub const LOCAL_BYTES: usize = 19;
    pub const READ_RECORDS: usize = 20;
    pub const REMOTE_REQUESTS: usize = 21;
    pub const WRITE_BYTES: usize = 22;
    pub const WRITE_TIME: usize = 23;
    pub const WRITE_RECORDS: usize = 24;
    // Push-based shuffle.
    pub const CORRUPT_CHUNKS: usize = 25;
    pub const FETCH_FALLBACKS: usize = 26;
    pub const MERGED_REMOTE_BLOCKS: usize = 27;
    pub const MERGED_LOCAL_BLOCKS: usize = 28;
    pub const MERGED_REMOTE_CHUNKS: usize = 29;
    pub const MERGED_LOCAL_CHUNKS: usize = 30;
    pub const MERGED_REMOTE_BYTES: usize = 31;
    pub const MERGED_LOCAL_BYTES: usize = 32;
    pub const MERGED_REMOTE_REQUESTS: usize = 33;
}
