//! Small event logs for the tests, and the history files they turn into.
#![allow(dead_code)] // each test file uses a part of this
use shs_format::container::{BlockKind, HIDDEN, Reader};
use shs_format::tasks::{Column, TaskBlock};
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;

/// The converted log. Its folder goes away with it.
pub struct History {
    _dir: tempfile::TempDir,
    pub reader: Reader,
}

pub fn history(lines: &[String]) -> History {
    limited(lines, Limits::default())
}

pub fn limited(lines: &[String], limits: Limits) -> History {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    std::fs::write(&log, lines.join("\n")).unwrap();
    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &limits).unwrap();
    let reader = Reader::open(&dir.path().join("out")).unwrap();
    History::new(dir, reader)
}

impl History {
    pub fn new(dir: tempfile::TempDir, reader: Reader) -> Self {
        Self { _dir: dir, reader }
    }

    pub fn message<T: shs_format::sizes::Known>(&self, kind: BlockKind) -> T {
        self.reader.message(kind, 0, 0).unwrap().unwrap()
    }

    /// With the rows that Spark dropped, which come first.
    pub fn all<T: shs_format::sizes::Known>(&self, kind: BlockKind) -> T {
        let hidden: Option<T> = self.reader.message(kind, HIDDEN, 0).unwrap();
        let mut all = hidden.unwrap_or_default();
        all.merge(&self.message::<T>(kind).encode_to_vec()[..]).unwrap();
        all
    }

    pub fn tasks(&self, stage: u64, attempt: u64) -> TaskBlock {
        tasks(&self.reader, stage, attempt)
    }
}

pub fn tasks(reader: &Reader, stage: u64, attempt: u64) -> TaskBlock {
    TaskBlock::read(|kind, a, b| reader.read(kind, a, b), stage, attempt).unwrap().unwrap()
}

pub fn text(block: &TaskBlock, column: u32) -> Vec<String> {
    let Column::Str { dict, codes } = block.column(column).unwrap() else { panic!("not text") };
    codes.iter().map(|&code| dict[code as usize].clone()).collect()
}

pub fn app_start() -> String {
    r#"{"Event":"SparkListenerApplicationStart","App Name":"demo","App ID":"app-1","Timestamp":1,"User":"u"}"#.into()
}

pub fn app_end() -> String {
    r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#.into()
}

pub fn job_start(id: u32, stages: &[u32]) -> String {
    let infos: Vec<_> = stages.iter().map(|&stage| stage_info(stage, "")).collect();
    format!(
        r#"{{"Event":"SparkListenerJobStart","Job ID":{id},"Submission Time":4,"Stage Infos":[{}],"Stage IDs":{stages:?}}}"#,
        infos.join(",")
    )
}

pub fn job_end(id: u32) -> String {
    format!(
        r#"{{"Event":"SparkListenerJobEnd","Job ID":{id},"Completion Time":31,"Job Result":{{"Result":"JobSucceeded"}}}}"#
    )
}

fn stage_info(id: u32, more: &str) -> String {
    format!(
        r#"{{"Stage ID":{id},"Stage Attempt ID":0,"Stage Name":"count","Number of Tasks":3{more}}}"#
    )
}

/// `more` is added to the stage's fields.
pub fn stage_start(id: u32, more: &str) -> String {
    let info = stage_info(id, &format!(r#","Submission Time":5{more}"#));
    format!(r#"{{"Event":"SparkListenerStageSubmitted","Stage Info":{info}}}"#)
}

pub fn stage_end(id: u32) -> String {
    let info = stage_info(id, r#","Submission Time":5,"Completion Time":30"#);
    format!(r#"{{"Event":"SparkListenerStageCompleted","Stage Info":{info}}}"#)
}

fn task_info(id: u32, more: &str) -> String {
    format!(
        r#"{{"Task ID":{id},"Index":{id},"Attempt":0,"Launch Time":10,"Executor ID":"1","Host":"h","Locality":"ANY","Speculative":false,"Getting Result Time":0{more},"Accumulables":[]}}"#
    )
}

pub fn task_start(stage: u32, id: u32) -> String {
    let info = task_info(id, r#","Finish Time":0,"Failed":false,"Killed":false"#);
    format!(
        r#"{{"Event":"SparkListenerTaskStart","Stage ID":{stage},"Stage Attempt ID":0,"Task Info":{info}}}"#
    )
}

/// `reason` is JSON, such as `{"Reason":"Success"}`.
pub fn task_end_with(stage: u32, id: u32, reason: &str) -> String {
    let (failed, killed) = match reason {
        r if r.contains("Success") => (false, false),
        r if r.contains("TaskKilled") => (false, true),
        _ => (true, false),
    };
    let info = task_info(id, &format!(r#","Finish Time":20,"Failed":{failed},"Killed":{killed}"#));
    format!(
        r#"{{"Event":"SparkListenerTaskEnd","Stage ID":{stage},"Stage Attempt ID":0,"Task Type":"ResultTask","Task End Reason":{reason},"Task Info":{info},"Task Metrics":{{"JVM GC Time":{},"Shuffle Read Metrics":{{"Total Records Read":3}}}}}}"#,
        id + 7
    )
}

pub fn task_end(stage: u32, id: u32) -> String {
    task_end_with(stage, id, r#"{"Reason":"Success"}"#)
}

pub fn executor_added(id: &str) -> String {
    format!(
        r#"{{"Event":"SparkListenerExecutorAdded","Timestamp":2,"Executor ID":"{id}","Executor Info":{{"Host":"h","Total Cores":4,"Log Urls":{{}}}}}}"#
    )
}

pub fn block_manager_added(executor: &str, off_heap: u32) -> String {
    format!(
        r#"{{"Event":"SparkListenerBlockManagerAdded","Block Manager ID":{{"Executor ID":"{executor}","Host":"h","Port":7}},"Maximum Memory":1000,"Timestamp":3,"Maximum Onheap Memory":1000,"Maximum Offheap Memory":{off_heap}}}"#
    )
}

/// `copies` is 0 when the block is removed. Spark then keeps the memory flag.
pub fn block_updated(executor: &str, block: &str, copies: u32, memory: u32) -> String {
    format!(
        r#"{{"Event":"SparkListenerBlockUpdated","Block Updated Info":{{"Block Manager ID":{{"Executor ID":"{executor}","Host":"h","Port":7}},"Block ID":"{block}","Storage Level":{{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":{copies}}},"Memory Size":{memory},"Disk Size":0}}}}"#
    )
}

/// A stage that caches RDD 0.
pub fn caching_stage(id: u32) -> String {
    let rdd = r#","RDD Info":[{"RDD ID":0,"Name":"numbers","Number of Partitions":3,"Storage Level":{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":1}}]"#;
    stage_start(id, rdd)
}
