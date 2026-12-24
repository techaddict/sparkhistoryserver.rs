//! The event log fields this step needs. Missing fields take the default Spark uses.
use anyhow::Result;
use serde::Deserialize;
use std::borrow::Cow;

#[derive(Debug)]
pub enum Event {
    LogStart(LogStart),
    AppStart(AppStart),
    AppEnd(AppEnd),
    JobStart(JobStart),
    JobEnd(JobEnd),
    StageSubmitted(StageEvent),
    StageCompleted(StageEvent),
    TaskStart(TaskStart),
    TaskEnd(Box<TaskEnd>),
}

#[derive(Debug, Deserialize)]
pub struct LogStart {
    #[serde(rename = "Spark Version")]
    pub version: String,
}

#[derive(Debug, Deserialize)]
pub struct AppStart {
    #[serde(rename = "App Name")]
    pub name: String,
    #[serde(rename = "App ID")]
    pub id: Option<String>,
    #[serde(rename = "Timestamp")]
    pub time: i64,
}

#[derive(Debug, Deserialize)]
pub struct AppEnd {
    #[serde(rename = "Timestamp")]
    pub time: i64,
}

#[derive(Debug, Deserialize)]
pub struct JobStart {
    #[serde(rename = "Job ID")]
    pub id: u64,
    #[serde(rename = "Submission Time")]
    pub time: Option<i64>,
    #[serde(rename = "Stage IDs", default)]
    pub stages: Vec<u64>,
}

#[derive(Debug, Deserialize)]
pub struct JobEnd {
    #[serde(rename = "Job ID")]
    pub id: u64,
    #[serde(rename = "Completion Time")]
    pub time: Option<i64>,
    #[serde(rename = "Job Result")]
    pub result: JobResult,
}

#[derive(Debug, Deserialize)]
pub struct JobResult {
    #[serde(rename = "Result")]
    pub result: String,
}

#[derive(Debug, Deserialize)]
pub struct StageEvent {
    #[serde(rename = "Stage Info")]
    pub info: StageInfo,
}

#[derive(Debug, Deserialize)]
pub struct StageInfo {
    #[serde(rename = "Stage ID")]
    pub id: u64,
    #[serde(rename = "Stage Attempt ID", default)]
    pub attempt: u64,
    #[serde(rename = "Stage Name")]
    pub name: String,
    #[serde(rename = "Number of Tasks")]
    pub tasks: u32,
    #[serde(rename = "Submission Time")]
    pub submitted: Option<i64>,
    #[serde(rename = "Completion Time")]
    pub completed: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct TaskStart {
    #[serde(rename = "Stage ID")]
    pub stage: u64,
    #[serde(rename = "Stage Attempt ID", default)]
    pub attempt: u64,
    #[serde(rename = "Task Info")]
    pub info: StartedTask,
}

#[derive(Debug, Deserialize)]
pub struct StartedTask {
    #[serde(rename = "Task ID")]
    pub id: i64,
}

#[derive(Debug, Deserialize)]
pub struct TaskEnd {
    #[serde(rename = "Stage ID")]
    pub stage: u64,
    #[serde(rename = "Stage Attempt ID", default)]
    pub attempt: u64,
    #[serde(rename = "Task Info")]
    pub info: TaskInfo,
    #[serde(rename = "Task Metrics", default)]
    pub metrics: Option<TaskMetrics>,
}

#[derive(Debug, Deserialize)]
pub struct TaskInfo {
    #[serde(rename = "Task ID")]
    pub id: i64,
    #[serde(rename = "Index")]
    pub index: i64,
    #[serde(rename = "Attempt", default = "unknown_attempt")]
    pub attempt: i64,
    #[serde(rename = "Partition ID", default = "unknown_partition")]
    pub partition: i64,
    #[serde(rename = "Launch Time")]
    pub launch: i64,
    #[serde(rename = "Finish Time")]
    pub finish: i64,
    #[serde(rename = "Getting Result Time", default)]
    pub getting_result: i64,
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Locality")]
    pub locality: String,
    #[serde(rename = "Speculative", default)]
    pub speculative: bool,
    #[serde(rename = "Failed", default)]
    pub failed: bool,
    #[serde(rename = "Killed", default)]
    pub killed: bool,
}

fn unknown_attempt() -> i64 {
    1
}

fn unknown_partition() -> i64 {
    -1
}

macro_rules! metrics {
    ($name:ident { $($field:ident = $key:literal),* $(,)? }) => {
        #[derive(Debug, Default, Deserialize)]
        #[serde(default)]
        pub struct $name { $(#[serde(rename = $key)] pub $field: i64),* }
    };
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct TaskMetrics {
    #[serde(rename = "Executor Deserialize Time")]
    pub deserialize_time: i64,
    #[serde(rename = "Executor Deserialize CPU Time")]
    pub deserialize_cpu_time: i64,
    #[serde(rename = "Executor Run Time")]
    pub run_time: i64,
    #[serde(rename = "Executor CPU Time")]
    pub cpu_time: i64,
    #[serde(rename = "Peak Execution Memory")]
    pub peak_memory: i64,
    #[serde(rename = "Result Size")]
    pub result_size: i64,
    #[serde(rename = "JVM GC Time")]
    pub gc_time: i64,
    #[serde(rename = "Result Serialization Time")]
    pub serialization_time: i64,
    #[serde(rename = "Memory Bytes Spilled")]
    pub memory_spilled: i64,
    #[serde(rename = "Disk Bytes Spilled")]
    pub disk_spilled: i64,
    #[serde(rename = "Shuffle Read Metrics")]
    pub shuffle_read: ShuffleRead,
    #[serde(rename = "Shuffle Write Metrics")]
    pub shuffle_write: ShuffleWrite,
    #[serde(rename = "Input Metrics")]
    pub input: Input,
    #[serde(rename = "Output Metrics")]
    pub output: Output,
}

metrics!(ShuffleRead {
    remote_blocks = "Remote Blocks Fetched",
    local_blocks = "Local Blocks Fetched",
    fetch_wait = "Fetch Wait Time",
    remote_bytes = "Remote Bytes Read",
    remote_to_disk = "Remote Bytes Read To Disk",
    local_bytes = "Local Bytes Read",
    records = "Total Records Read",
    remote_requests = "Remote Requests Duration",
});
metrics!(ShuffleWrite {
    bytes = "Shuffle Bytes Written",
    time = "Shuffle Write Time",
    records = "Shuffle Records Written",
});
metrics!(Input { bytes = "Bytes Read", records = "Records Read" });
metrics!(Output { bytes = "Bytes Written", records = "Records Written" });

#[derive(Deserialize)]
struct Name {
    #[serde(rename = "Event")]
    event: String,
}

/// Returns `None` for events this step ignores. Spark puts the name first, so it is read cheaply.
pub fn parse(line: &[u8]) -> Result<Option<Event>> {
    const PREFIX: &[u8] = b"{\"Event\":\"";
    let name = match line.strip_prefix(PREFIX) {
        Some(rest) => Cow::Borrowed(rest.split(|&byte| byte == b'"').next().unwrap_or_default()),
        None => Cow::Owned(serde_json::from_slice::<Name>(line)?.event.into_bytes()),
    };
    Ok(Some(match &*name {
        b"SparkListenerLogStart" => Event::LogStart(serde_json::from_slice(line)?),
        b"SparkListenerApplicationStart" => Event::AppStart(serde_json::from_slice(line)?),
        b"SparkListenerApplicationEnd" => Event::AppEnd(serde_json::from_slice(line)?),
        b"SparkListenerJobStart" => Event::JobStart(serde_json::from_slice(line)?),
        b"SparkListenerJobEnd" => Event::JobEnd(serde_json::from_slice(line)?),
        b"SparkListenerStageSubmitted" => Event::StageSubmitted(serde_json::from_slice(line)?),
        b"SparkListenerStageCompleted" => Event::StageCompleted(serde_json::from_slice(line)?),
        b"SparkListenerTaskStart" => Event::TaskStart(serde_json::from_slice(line)?),
        b"SparkListenerTaskEnd" => Event::TaskEnd(serde_json::from_slice(line)?),
        _ => return Ok(None),
    }))
}
