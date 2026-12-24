//! Why a task ended, and the text Spark shows for it.
use crate::events::BlockManagerId;
use serde::Deserialize;

/// Each kind of reason uses some of these fields.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Reason {
    #[serde(rename = "Reason")]
    pub kind: String,
    #[serde(rename = "Kill Reason")]
    kill_reason: Option<String>,
    #[serde(rename = "Class Name")]
    class: Option<String>,
    #[serde(rename = "Description")]
    description: Option<String>,
    #[serde(rename = "Stack Trace")]
    stack_trace: Option<Vec<Frame>>,
    #[serde(rename = "Full Stack Trace")]
    full_stack_trace: Option<String>,
    #[serde(rename = "Block Manager Address")]
    address: Option<BlockManagerId>,
    #[serde(rename = "Shuffle ID")]
    shuffle: i64,
    #[serde(rename = "Map ID")]
    map: i64,
    #[serde(rename = "Map Index")]
    map_index: Option<i64>,
    #[serde(rename = "Reduce ID")]
    reduce: i64,
    #[serde(rename = "Message")]
    message: Option<String>,
    #[serde(rename = "Job ID")]
    job: Option<i64>,
    #[serde(rename = "Partition ID")]
    partition: Option<i64>,
    #[serde(rename = "Attempt Number")]
    attempt: Option<i64>,
    #[serde(rename = "Executor ID")]
    executor: Option<String>,
    #[serde(rename = "Exit Caused By App")]
    caused_by_app: Option<bool>,
    #[serde(rename = "Loss Reason")]
    loss_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Frame {
    #[serde(rename = "Declaring Class")]
    class: String,
    #[serde(rename = "Method Name")]
    method: String,
    #[serde(rename = "File Name")]
    file: Option<String>,
    #[serde(rename = "Line Number")]
    line: i64,
}

/// How much one task end changes each counter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Counts {
    pub completed: i32,
    pub failed: i32,
    pub killed: i32,
    pub active: i32,
}

impl Reason {
    pub fn is_resubmitted(&self) -> bool {
        self.kind == "Resubmitted"
    }

    pub fn counts(&self) -> Counts {
        let (completed, failed, killed, active) = match self.kind.as_str() {
            "Success" => (1, 0, 0, 1),
            "TaskKilled" | "TaskCommitDenied" => (0, 0, 1, 1),
            "Resubmitted" => (0, 1, 0, 0), // the task had already ended once
            _ => (0, 1, 0, 1),
        };
        Counts { completed, failed, killed, active }
    }

    /// The task's error message.
    pub fn error(&self) -> Option<String> {
        match self.kind.as_str() {
            "Success" => None,
            "TaskKilled" => Some(self.kill_reason().to_owned()),
            _ => Some(self.text()),
        }
    }

    /// What a killed task counts under in the stage's and job's summary.
    pub fn killed_as(&self) -> Option<String> {
        match self.kind.as_str() {
            "TaskKilled" => Some(self.kill_reason().to_owned()),
            "TaskCommitDenied" => Some(self.text()),
            _ => None,
        }
    }

    fn kill_reason(&self) -> &str {
        self.kill_reason.as_deref().unwrap_or("unknown reason")
    }

    /// Spark's `toErrorString`.
    fn text(&self) -> String {
        match self.kind.as_str() {
            "Resubmitted" => "Resubmitted (resubmitted due to lost executor)".into(),
            "FetchFailed" => self.fetch_failed(),
            "ExceptionFailure" => match &self.full_stack_trace {
                Some(trace) => trace.clone(),
                None => self.exception(),
            },
            "TaskResultLost" => "TaskResultLost (result lost from block manager)".into(),
            "TaskCommitDenied" => format!(
                "TaskCommitDenied (Driver denied task commit) for job: {}, partition: {}, attemptNumber: {}",
                self.job.unwrap_or(-1),
                self.partition.unwrap_or(-1),
                self.attempt.unwrap_or(-1)
            ),
            "ExecutorLostFailure" => {
                let cause = match self.caused_by_app.unwrap_or(true) {
                    true => "caused by one of the running tasks",
                    false => "unrelated to the running tasks",
                };
                let executor = self.executor.as_deref().unwrap_or("Unknown");
                let reason = self.loss_reason.as_ref().map(|r| format!(" Reason: {r}"));
                format!(
                    "ExecutorLostFailure (executor {executor} exited {cause}){}",
                    reason.unwrap_or_default()
                )
            }
            "ExecutorShutdownFailure" => format!(
                "ExecutorShutdownFailure (executor {} was shutting down)",
                self.executor.as_deref().unwrap_or_default()
            ),
            other => other.to_owned(), // UnknownReason
        }
    }

    fn fetch_failed(&self) -> String {
        let address = match &self.address {
            Some(id) => format!("BlockManagerId({}, {}, {}, None)", id.executor, id.host, id.port),
            None => "null".into(),
        };
        let index = self.map_index.filter(|&index| index != i64::from(i32::MIN));
        let index = index.map_or("Unknown".into(), |index| index.to_string());
        format!(
            "FetchFailed({address}, shuffleId={}, mapIndex={index}, mapId={}, reduceId={}, message=\n{}\n)",
            self.shuffle,
            self.map,
            self.reduce,
            self.message.as_deref().unwrap_or("Unknown reason")
        )
    }

    /// For logs older than Spark 1.4, which have no full stack trace.
    fn exception(&self) -> String {
        let frames: Vec<_> =
            self.stack_trace.iter().flatten().map(|frame| format!("        {frame}")).collect();
        format!(
            "{}: {}\n{}",
            self.class.as_deref().unwrap_or_default(),
            self.description.as_deref().unwrap_or_default(),
            frames.join("\n")
        )
    }
}

/// As Java prints a `StackTraceElement`.
impl std::fmt::Display for Frame {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}.{}", self.class, self.method)?;
        match (&self.file, self.line) {
            (_, -2) => write!(f, "(Native Method)"),
            (Some(file), line) if line >= 0 => write!(f, "({file}:{line})"),
            (Some(file), _) => write!(f, "({file})"),
            (None, _) => write!(f, "(Unknown Source)"),
        }
    }
}
