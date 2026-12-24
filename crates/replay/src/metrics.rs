//! Task metrics and peak executor metrics, as arrays so they can be added and compared in a loop.
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use shs_format::columns::{METRIC_COUNT, metric as m};
use shs_format::peaks;
use shs_format::proto::PeakMetrics;
use std::borrow::Cow;

/// One value per position in `shs_format::columns::metric`. Spark uses zeros for missing metrics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Metrics(pub [i64; METRIC_COUNT]);

impl Default for Metrics {
    fn default() -> Self {
        Self([0; METRIC_COUNT])
    }
}

impl Metrics {
    pub fn add(&mut self, other: &Metrics) {
        self.0.iter_mut().zip(other.0).for_each(|(total, value)| *total += value);
    }
}

impl<'de> Deserialize<'de> for Metrics {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Option::<TaskMetrics>::deserialize(deserializer)?.unwrap_or_default().into())
    }
}

macro_rules! metrics {
    ($name:ident { $($field:ident = $key:literal),* $(,)? } $($part:ident: $kind:ident = $part_key:literal),*) => {
        #[derive(Debug, Default, Deserialize)]
        #[serde(default)]
        struct $name {
            $(#[serde(rename = $key)] $field: i64,)*
            $(#[serde(rename = $part_key)] $part: Option<$kind>,)*
        }
    };
}

metrics!(TaskMetrics {
    deserialize_time = "Executor Deserialize Time",
    deserialize_cpu_time = "Executor Deserialize CPU Time",
    run_time = "Executor Run Time",
    cpu_time = "Executor CPU Time",
    peak_memory = "Peak Execution Memory",
    result_size = "Result Size",
    gc_time = "JVM GC Time",
    serialization_time = "Result Serialization Time",
    memory_spilled = "Memory Bytes Spilled",
    disk_spilled = "Disk Bytes Spilled",
}
    read: ShuffleRead = "Shuffle Read Metrics",
    write: ShuffleWrite = "Shuffle Write Metrics",
    input: Input = "Input Metrics",
    output: Output = "Output Metrics"
);
metrics!(ShuffleRead {
    remote_blocks = "Remote Blocks Fetched",
    local_blocks = "Local Blocks Fetched",
    fetch_wait = "Fetch Wait Time",
    remote_bytes = "Remote Bytes Read",
    remote_to_disk = "Remote Bytes Read To Disk",
    local_bytes = "Local Bytes Read",
    records = "Total Records Read",
    remote_requests = "Remote Requests Duration",
} push: PushRead = "Push Based Shuffle");
metrics!(PushRead {
    corrupt_chunks = "Corrupt Merged Block Chunks",
    fallbacks = "Merged Fetch Fallback Count",
    remote_blocks = "Merged Remote Blocks Fetched",
    local_blocks = "Merged Local Blocks Fetched",
    remote_chunks = "Merged Remote Chunks Fetched",
    local_chunks = "Merged Local Chunks Fetched",
    remote_bytes = "Merged Remote Bytes Read",
    local_bytes = "Merged Local Bytes Read",
    remote_requests = "Merged Remote Requests Duration",
});
metrics!(ShuffleWrite {
    bytes = "Shuffle Bytes Written",
    time = "Shuffle Write Time",
    records = "Shuffle Records Written",
});
metrics!(Input { bytes = "Bytes Read", records = "Records Read" });
metrics!(Output { bytes = "Bytes Written", records = "Records Written" });

impl From<TaskMetrics> for Metrics {
    fn from(task: TaskMetrics) -> Self {
        let read = task.read.unwrap_or_default();
        let push = read.push.unwrap_or_default();
        let write = task.write.unwrap_or_default();
        let input = task.input.unwrap_or_default();
        let output = task.output.unwrap_or_default();
        let mut all = [0; METRIC_COUNT];
        all[m::DESERIALIZE_TIME] = task.deserialize_time;
        all[m::DESERIALIZE_CPU_TIME] = task.deserialize_cpu_time;
        all[m::RUN_TIME] = task.run_time;
        all[m::CPU_TIME] = task.cpu_time;
        all[m::PEAK_MEMORY] = task.peak_memory;
        all[m::RESULT_SIZE] = task.result_size;
        all[m::GC_TIME] = task.gc_time;
        all[m::SERIALIZATION_TIME] = task.serialization_time;
        all[m::MEMORY_SPILLED] = task.memory_spilled;
        all[m::DISK_SPILLED] = task.disk_spilled;
        all[m::INPUT_BYTES] = input.bytes;
        all[m::INPUT_RECORDS] = input.records;
        all[m::OUTPUT_BYTES] = output.bytes;
        all[m::OUTPUT_RECORDS] = output.records;
        all[m::REMOTE_BLOCKS] = read.remote_blocks;
        all[m::LOCAL_BLOCKS] = read.local_blocks;
        all[m::FETCH_WAIT] = read.fetch_wait;
        all[m::REMOTE_BYTES] = read.remote_bytes;
        all[m::REMOTE_BYTES_TO_DISK] = read.remote_to_disk;
        all[m::LOCAL_BYTES] = read.local_bytes;
        all[m::READ_RECORDS] = read.records;
        all[m::REMOTE_REQUESTS] = read.remote_requests;
        all[m::WRITE_BYTES] = write.bytes;
        all[m::WRITE_TIME] = write.time;
        all[m::WRITE_RECORDS] = write.records;
        all[m::CORRUPT_CHUNKS] = push.corrupt_chunks;
        all[m::FETCH_FALLBACKS] = push.fallbacks;
        all[m::MERGED_REMOTE_BLOCKS] = push.remote_blocks;
        all[m::MERGED_LOCAL_BLOCKS] = push.local_blocks;
        all[m::MERGED_REMOTE_CHUNKS] = push.remote_chunks;
        all[m::MERGED_LOCAL_CHUNKS] = push.local_chunks;
        all[m::MERGED_REMOTE_BYTES] = push.remote_bytes;
        all[m::MERGED_LOCAL_BYTES] = push.local_bytes;
        all[m::MERGED_REMOTE_REQUESTS] = push.remote_requests;
        Self(all)
    }
}

/// One reading of an executor's metrics. A name the log does not have counts as 0.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutorMetrics(pub [i64; peaks::COUNT]);

impl Default for ExecutorMetrics {
    fn default() -> Self {
        Self([0; peaks::COUNT])
    }
}

impl<'de> Deserialize<'de> for ExecutorMetrics {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Values;
        impl<'de> Visitor<'de> for Values {
            type Value = ExecutorMetrics;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("executor metrics")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(ExecutorMetrics::default())
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut metrics = ExecutorMetrics::default();
                while let Some(name) = map.next_key::<Cow<str>>()? {
                    match peaks::position(&name) {
                        Some(position) => metrics.0[position] = map.next_value()?,
                        None => drop(map.next_value::<IgnoredAny>()?),
                    }
                }
                Ok(metrics)
            }
        }
        deserializer.deserialize_any(Values)
    }
}

/// The highest value seen of each metric.
#[derive(Debug, Clone, Copy)]
pub struct Peaks([i64; peaks::COUNT]);

impl Default for Peaks {
    /// As in Spark, -1 in the first place means that no reading came in yet.
    fn default() -> Self {
        let mut values = [0; peaks::COUNT];
        values[0] = -1;
        Self(values)
    }
}

impl Peaks {
    /// Returns whether any metric went up.
    pub fn raise(&mut self, reading: &ExecutorMetrics) -> bool {
        let mut raised = false;
        for (peak, &value) in self.0.iter_mut().zip(&reading.0) {
            if value > *peak {
                (*peak, raised) = (value, true);
            }
        }
        raised
    }

    pub fn message(&self) -> Option<PeakMetrics> {
        (self.0[0] > -1).then(|| PeakMetrics { values: self.0.to_vec() })
    }
}
