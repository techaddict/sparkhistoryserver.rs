//! The event log fields the replay needs. Missing fields take the default Spark uses.
use crate::accumulables::Accumulables;
use crate::metrics::{ExecutorMetrics, Metrics};
use crate::reason::Reason;
use crate::scala_order::{Table, hash_pair, hash_str, string_map_order};
use crate::state::plan::Graph;
use anyhow::Result;
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::de::StrRead;
use serde_json::value::RawValue;
use shs_format::proto::TextEntry;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::marker::PhantomData;

/// Spark reads a `null` like a missing field.
fn or_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    deserializer: D,
) -> Result<T, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

pub type Text = BTreeMap<String, String>;

/// A map in the order of the log.
#[derive(Debug)]
pub struct Entries<T>(pub Vec<(String, T)>);

impl<T> Default for Entries<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl Entries<String> {
    /// In the order of the map that Spark's `JsonProtocol.mapFromJson` makes.
    pub fn in_protocol_order(mut self) -> Vec<TextEntry> {
        // On its way, the map is a `mutable.HashSet` of pairs.
        let table = Table::with_len(self.0.len());
        self.0.sort_by_key(|(key, value)| table.key(hash_pair((hash_str(key), hash_str(value)))));
        self.into_text()
    }

    /// In the order of the map that a Scala program makes from the log.
    pub fn into_text(mut self) -> Vec<TextEntry> {
        string_map_order(&mut self.0, |(key, _)| key);
        self.0.into_iter().map(|(key, value)| TextEntry { key, value }).collect()
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Entries<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Ordered<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Ordered<T> {
            type Value = Entries<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a map")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries<T>, A::Error> {
                let mut entries: Vec<(String, T)> = Vec::new();
                let mut positions = HashMap::new();
                while let Some((key, value)) = map.next_entry::<String, T>()? {
                    let position = *positions.entry(key.clone()).or_insert(entries.len());
                    match entries.get_mut(position) {
                        Some(entry) => entry.1 = value,
                        None => entries.push((key, value)),
                    }
                }
                Ok(Entries(entries))
            }
        }

        deserializer.deserialize_map(Ordered(PhantomData))
    }
}

#[derive(Debug)]
pub enum Event {
    LogStart(LogStart),
    /// The last thing that our plugin writes.
    WriterEnd(WriterEnd),
    AppStart(AppStart),
    AppEnd(AppEnd),
    Environment(Box<EnvironmentUpdate>),
    ResourceProfile(ResourceProfile),
    ExecutorAdded(ExecutorAdded),
    ExecutorRemoved(ExecutorRemoved),
    /// The flag says whether the executor or node is excluded or back in use.
    Excluded(Exclusion, bool),
    ExcludedForStage(Exclusion),
    BlockManagerAdded(BlockManagerAdded),
    BlockUpdated(BlockUpdated),
    Unpersist(Unpersist),
    ProcessAdded(ProcessAdded),
    MetricsUpdate(MetricsUpdate),
    StageMetrics(Box<StageMetrics>),
    JobStart(JobStart),
    JobEnd(JobEnd),
    StageSubmitted(StageSubmitted),
    StageCompleted(StageCompleted),
    TaskStart(Box<TaskStart>),
    TaskEnd(Box<TaskEnd>),
    SqlStart(Box<SqlStart>),
    SqlPlanUpdate(Box<SqlPlanUpdate>),
    SqlMetrics(SqlMetrics),
    SqlEnd(SqlEnd),
    DriverUpdates(DriverUpdates),
    QueryStarted(QueryStarted),
    QueryProgress(QueryProgress),
    QueryTerminated(QueryTerminated),
    Client(Server, ClientStep, Box<ClientEvent>),
}

#[derive(Debug, Deserialize)]
pub struct WriterEnd {
    /// How many events Spark's queue had no room for.
    #[serde(rename = "Dropped Events")]
    pub dropped: i64,
}

#[derive(Debug, Deserialize)]
pub struct LogStart {
    #[serde(rename = "Spark Version")]
    pub version: String,
}

/// Without its name, time or user, Spark does not list the application. The texts may be `null`.
#[derive(Debug, Deserialize)]
pub struct AppStart {
    #[serde(rename = "App Name", deserialize_with = "or_default")]
    pub name: String,
    #[serde(rename = "App ID")]
    pub id: Option<String>,
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "User", deserialize_with = "or_default")]
    pub user: String,
    #[serde(rename = "App Attempt ID")]
    pub attempt: Option<String>,
    #[serde(rename = "Driver Logs")]
    pub driver_logs: Option<Entries<String>>,
    #[serde(rename = "Driver Attributes")]
    pub driver_attributes: Option<Entries<String>>,
}

#[derive(Debug, Deserialize)]
pub struct AppEnd {
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "ExitCode")]
    pub exit_code: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct EnvironmentUpdate {
    #[serde(rename = "JVM Information", default, deserialize_with = "or_default")]
    pub jvm: Text,
    #[serde(rename = "Spark Properties", default, deserialize_with = "or_default")]
    pub spark: Text,
    #[serde(rename = "Hadoop Properties")]
    pub hadoop: Option<Text>,
    #[serde(rename = "System Properties", default, deserialize_with = "or_default")]
    pub system: Text,
    #[serde(rename = "Metrics Properties")]
    pub metrics: Option<Text>,
    #[serde(rename = "Classpath Entries", default, deserialize_with = "or_default")]
    pub classpath: Text,
}

#[derive(Debug, Deserialize)]
pub struct ResourceProfile {
    #[serde(rename = "Resource Profile Id")]
    pub id: i32,
    #[serde(rename = "Executor Resource Requests", default, deserialize_with = "or_default")]
    pub executor: BTreeMap<String, ExecutorRequest>,
    #[serde(rename = "Task Resource Requests", default, deserialize_with = "or_default")]
    pub task: BTreeMap<String, TaskRequest>,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorRequest {
    #[serde(rename = "Resource Name")]
    pub name: String,
    #[serde(rename = "Amount")]
    pub amount: i64,
    #[serde(rename = "Discovery Script", default, deserialize_with = "or_default")]
    pub discovery_script: String,
    #[serde(rename = "Vendor", default, deserialize_with = "or_default")]
    pub vendor: String,
}

#[derive(Debug, Deserialize)]
pub struct TaskRequest {
    #[serde(rename = "Resource Name")]
    pub name: String,
    #[serde(rename = "Amount")]
    pub amount: f64,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorAdded {
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "Executor ID")]
    pub id: String,
    #[serde(rename = "Executor Info")]
    pub info: ExecutorInfo,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorInfo {
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Total Cores")]
    pub cores: i32,
    #[serde(rename = "Log Urls", default, deserialize_with = "or_default")]
    pub logs: Entries<String>,
    #[serde(rename = "Attributes")]
    pub attributes: Option<Entries<String>>,
    #[serde(rename = "Resources")]
    pub resources: Option<Entries<Resource>>,
    #[serde(rename = "Resource Profile Id")]
    pub profile: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct Resource {
    pub name: String,
    #[serde(default, deserialize_with = "or_default")]
    pub addresses: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorRemoved {
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "Executor ID")]
    pub id: String,
    #[serde(rename = "Removed Reason")]
    pub reason: Option<String>,
}

/// Spark renamed "blacklisted" to "excluded" in 3.1. Both names have the same fields, and the
/// events for a node have a host in place of an executor.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Exclusion {
    pub executor_id: Option<String>,
    pub host_id: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub stage_id: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub stage_attempt_id: i32,
}

#[derive(Debug, Deserialize)]
pub struct BlockManagerId {
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Port")]
    pub port: i32,
}

#[derive(Debug, Deserialize)]
pub struct BlockManagerAdded {
    #[serde(rename = "Block Manager ID")]
    pub manager: BlockManagerId,
    #[serde(rename = "Maximum Memory")]
    pub memory: i64,
    #[serde(rename = "Timestamp")]
    pub time: Option<i64>,
    #[serde(rename = "Maximum Onheap Memory")]
    pub on_heap: Option<i64>,
    #[serde(rename = "Maximum Offheap Memory")]
    pub off_heap: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct BlockUpdated {
    #[serde(rename = "Block Updated Info")]
    pub info: BlockInfo,
}

#[derive(Debug, Deserialize)]
pub struct BlockInfo {
    #[serde(rename = "Block Manager ID")]
    pub manager: BlockManagerId,
    #[serde(rename = "Block ID")]
    pub block: String,
    #[serde(rename = "Storage Level")]
    pub level: StorageLevel,
    #[serde(rename = "Memory Size")]
    pub memory: i64,
    #[serde(rename = "Disk Size")]
    pub disk: i64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Deserialize)]
pub struct StorageLevel {
    #[serde(rename = "Use Disk")]
    pub disk: bool,
    #[serde(rename = "Use Memory")]
    pub memory: bool,
    #[serde(rename = "Use Off Heap", default, deserialize_with = "or_default")]
    pub off_heap: bool,
    #[serde(rename = "Deserialized")]
    pub deserialized: bool,
    #[serde(rename = "Replication")]
    pub replication: i32,
}

impl StorageLevel {
    pub const NONE: Self =
        Self { disk: false, memory: false, off_heap: false, deserialized: false, replication: 1 };

    pub fn is_valid(&self) -> bool {
        (self.memory || self.disk) && self.replication > 0
    }

    pub fn description(&self) -> String {
        let disk = if self.disk { "Disk " } else { "" };
        let memory = match (self.memory, self.off_heap) {
            (true, true) => "Memory (off heap) ",
            (true, false) => "Memory ",
            _ => "",
        };
        let form = if self.deserialized { "Deserialized" } else { "Serialized" };
        format!("{disk}{memory}{form} {}x Replicated", self.replication)
    }
}

#[derive(Debug, Deserialize)]
pub struct Unpersist {
    #[serde(rename = "RDD ID")]
    pub rdd: i32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessAdded {
    pub time: i64,
    pub process_id: String,
    pub info: ProcessInfo,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessInfo {
    pub host_port: String,
    pub cores: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub log_url_info: Entries<String>,
}

#[derive(Debug, Deserialize)]
pub struct MetricsUpdate {
    #[serde(rename = "Executor ID")]
    pub executor: String,
    /// Empty in logs, except for a driver that runs tasks itself. Only SQL queries use it: for the
    /// tasks themselves it could only add zeros to those still running at the end of the log.
    #[serde(rename = "Metrics Updated", default, deserialize_with = "or_default")]
    pub tasks: Vec<TaskUpdate>,
    #[serde(rename = "Executor Metrics Updated")]
    pub updates: Option<Vec<StagePeaks>>,
}

#[derive(Debug, Deserialize)]
pub struct TaskUpdate {
    #[serde(rename = "Task ID")]
    pub task: i64,
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID")]
    pub attempt: i32,
    #[serde(rename = "Accumulator Updates", default)]
    pub accumulables: Accumulables,
}

#[derive(Debug, Deserialize)]
pub struct StagePeaks {
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID")]
    pub attempt: i32,
    #[serde(rename = "Executor Metrics", default)]
    pub metrics: ExecutorMetrics,
}

#[derive(Debug, Deserialize)]
pub struct StageMetrics {
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID")]
    pub attempt: i32,
    #[serde(rename = "Executor Metrics", default)]
    pub metrics: ExecutorMetrics,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Properties {
    #[serde(rename = "spark.job.description")]
    pub description: Option<String>,
    #[serde(rename = "spark.jobGroup.id")]
    pub group: Option<String>,
    #[serde(rename = "spark.job.tags")]
    pub tags: Option<String>,
    #[serde(rename = "spark.sql.execution.id")]
    pub sql_execution: Option<String>,
    #[serde(rename = "spark.scheduler.pool")]
    pub pool: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct JobStart {
    #[serde(rename = "Job ID")]
    pub id: i32,
    #[serde(rename = "Submission Time")]
    pub time: Option<i64>,
    #[serde(rename = "Stage IDs")]
    stage_ids: Vec<i32>,
    #[serde(rename = "Stage Infos")]
    stages: Option<Vec<StageInfo>>,
    #[serde(rename = "Properties")]
    pub properties: Option<Properties>,
}

impl JobStart {
    /// Before Spark 1.2, logs had only the IDs of the stages. Otherwise Spark does not use those.
    pub fn take_stages(&mut self) -> Vec<StageInfo> {
        let unknown = |id: &i32| StageInfo {
            id: *id,
            name: "unknown".into(),
            details: Some("unknown".into()),
            ..Default::default()
        };
        self.stages.take().unwrap_or_else(|| self.stage_ids.iter().map(unknown).collect())
    }
}

#[derive(Debug, Deserialize)]
pub struct JobEnd {
    #[serde(rename = "Job ID")]
    pub id: i32,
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
pub struct StageSubmitted {
    #[serde(rename = "Stage Info")]
    pub info: StageInfo,
    #[serde(rename = "Properties")]
    pub properties: Option<Properties>,
}

#[derive(Debug, Deserialize)]
pub struct StageCompleted {
    #[serde(rename = "Stage Info")]
    pub info: StageInfo,
}

#[derive(Debug, Default, Deserialize, Clone)]
pub struct StageInfo {
    #[serde(rename = "Stage ID")]
    pub id: i32,
    #[serde(rename = "Stage Attempt ID", default, deserialize_with = "or_default")]
    pub attempt: i32,
    #[serde(rename = "Stage Name")]
    pub name: String,
    #[serde(rename = "Number of Tasks")]
    pub tasks: i32,
    #[serde(rename = "RDD Info", default, deserialize_with = "or_default")]
    pub rdds: Vec<RddInfo>,
    #[serde(rename = "Details")]
    pub details: Option<String>,
    #[serde(rename = "Submission Time")]
    pub submitted: Option<i64>,
    #[serde(rename = "Completion Time")]
    pub completed: Option<i64>,
    #[serde(rename = "Failure Reason")]
    pub failure: Option<String>,
    #[serde(rename = "Accumulables", default)]
    pub accumulables: Accumulables,
    #[serde(rename = "Shuffle Push Enabled")]
    pub push_enabled: Option<bool>,
    #[serde(rename = "Shuffle Push Mergers Count")]
    pub push_mergers: Option<i32>,
    #[serde(rename = "Resource Profile Id")]
    pub profile: Option<i32>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RddInfo {
    #[serde(rename = "RDD ID")]
    pub id: i32,
    #[serde(rename = "Name")]
    pub name: String,
    #[serde(rename = "Number of Partitions")]
    pub partitions: i32,
    #[serde(rename = "Storage Level")]
    pub level: StorageLevel,
    /// The innermost comes first.
    #[serde(rename = "Scope", default, deserialize_with = "scopes")]
    pub scopes: Vec<Scope>,
    #[serde(rename = "Callsite", default, deserialize_with = "or_default")]
    pub callsite: String,
    #[serde(rename = "Parent IDs", default, deserialize_with = "or_default")]
    pub parents: Vec<i32>,
    #[serde(rename = "Barrier", default, deserialize_with = "or_default")]
    pub barrier: bool,
    #[serde(rename = "DeterministicLevel")]
    pub output_level: Option<String>,
}

/// The operation that made an RDD, or one around it.
#[derive(Debug, Default, Clone)]
pub struct Scope {
    pub id: String,
    pub name: String,
}

/// Spark's JSON parser allows no more levels, and ours needs a limit too: code that goes through a
/// plan could run out of stack.
const MAX_LEVELS: usize = 1000;

/// Reads the JSON at the start of `text`, which can have more levels than the parser allows by
/// default.
fn deep<'a, T>(
    text: &'a str,
    read: impl FnOnce(&mut serde_json::Deserializer<StrRead<'a>>) -> serde_json::Result<T>,
) -> serde_json::Result<T> {
    check_levels(text.as_bytes())?;
    let mut json = serde_json::Deserializer::from_str(text);
    json.disable_recursion_limit();
    read(&mut json)
}

/// Fails if the JSON at the start of `text` has too many levels. The rest is left to the parser.
fn check_levels(text: &[u8]) -> serde_json::Result<()> {
    let (mut levels, mut at) = (0, 0);
    while let Some(byte) = text.get(at) {
        at += 1;
        match byte {
            b'"' => {
                while let Some(skip) = text[at..].iter().position(|b| matches!(b, b'"' | b'\\')) {
                    at += skip + 1;
                    if text[at - 1] == b'"' {
                        break;
                    }
                    at = text.len().min(at + 1);
                }
            }
            b'{' | b'[' => {
                levels += 1;
                if levels > MAX_LEVELS {
                    return Err(serde::de::Error::custom("too many levels"));
                }
            }
            b'}' | b']' => {
                levels = levels.saturating_sub(1);
                if levels == 0 {
                    break;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "lowercase")]
enum ScopeField {
    Id,
    Name,
    Parent,
    #[serde(other)]
    Other,
}

/// Adds a scope and then those around it, which the log has inside each other.
struct Scopes<'a>(&'a mut Vec<Scope>);

impl<'de> DeserializeSeed<'de> for Scopes<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_option(self)
    }
}

impl<'de> Visitor<'de> for Scopes<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a scope")
    }

    fn visit_none<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_map(self)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let position = self.0.len();
        self.0.push(Scope::default());
        while let Some(field) = map.next_key()? {
            match field {
                ScopeField::Id => {
                    self.0[position].id = map.next_value::<Option<_>>()?.unwrap_or_default();
                }
                ScopeField::Name => {
                    self.0[position].name = map.next_value::<Option<_>>()?.unwrap_or_default();
                }
                ScopeField::Parent => {
                    self.0.truncate(position + 1);
                    map.next_value_seed(Scopes(self.0))?;
                }
                ScopeField::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

/// The log has the scopes as text with JSON in it. Like Spark, this ignores text after the JSON.
fn scopes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Scope>, D::Error> {
    let mut scopes = Vec::new();
    if let Some(text) = Option::<Cow<str>>::deserialize(deserializer)? {
        deep(&text, |json| Scopes(&mut scopes).deserialize(serde_stacker::Deserializer::new(json)))
            .map_err(serde::de::Error::custom)?;
    }
    Ok(scopes)
}

#[derive(Debug, Deserialize)]
pub struct TaskStart {
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID", default, deserialize_with = "or_default")]
    pub attempt: i32,
    #[serde(rename = "Task Info")]
    pub info: TaskInfo,
}

#[derive(Debug, Deserialize)]
pub struct TaskEnd {
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID", default, deserialize_with = "or_default")]
    pub attempt: i32,
    #[serde(rename = "Task End Reason")]
    pub reason: Reason,
    #[serde(rename = "Task Info")]
    pub info: TaskInfo,
    #[serde(rename = "Task Executor Metrics", default)]
    pub peaks: ExecutorMetrics,
    #[serde(rename = "Task Metrics", default)]
    pub metrics: Metrics,
}

#[derive(Debug, Deserialize, Clone)]
pub struct TaskInfo {
    #[serde(rename = "Task ID")]
    pub id: i64,
    #[serde(rename = "Index")]
    pub index: u32,
    #[serde(rename = "Attempt", default = "unknown_attempt")]
    pub attempt: i64,
    #[serde(rename = "Partition ID", default = "unknown_partition")]
    pub partition: i64,
    #[serde(rename = "Launch Time")]
    pub launch: i64,
    #[serde(rename = "Finish Time")]
    pub finish: i64,
    #[serde(rename = "Getting Result Time")]
    pub getting_result: i64,
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Locality")]
    pub locality: String,
    #[serde(rename = "Speculative", default, deserialize_with = "or_default")]
    pub speculative: bool,
    #[serde(rename = "Failed")]
    pub failed: bool,
    #[serde(rename = "Killed", default, deserialize_with = "or_default")]
    pub killed: bool,
    #[serde(rename = "Accumulables", default)]
    pub accumulables: Accumulables,
}

fn unknown_attempt() -> i64 {
    1
}

fn unknown_partition() -> i64 {
    -1
}

impl TaskInfo {
    pub fn status(&self) -> &'static str {
        match (self.finish != 0, self.failed, self.killed) {
            (false, _, _) if self.getting_result != 0 => "GET RESULT",
            (false, _, _) => "RUNNING",
            (_, true, _) => "FAILED",
            (_, _, true) => "KILLED",
            _ => "SUCCESS",
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SqlStart {
    #[serde(rename = "executionId", deserialize_with = "or_default")]
    pub id: i64,
    #[serde(rename = "rootExecutionId")]
    pub root: Option<i64>,
    #[serde(rename = "queryId")]
    pub query: Option<String>,
    pub description: Option<String>,
    pub details: Option<String>,
    #[serde(rename = "physicalPlanDescription")]
    pub plan_description: Option<String>,
    /// `None` for a plan that Spark can't draw.
    #[serde(rename = "sparkPlanInfo", deserialize_with = "graph")]
    pub graph: Option<Graph>,
    #[serde(deserialize_with = "or_default")]
    pub time: i64,
    #[serde(rename = "modifiedConfigs", deserialize_with = "or_default")]
    pub configs: Text,
    #[serde(rename = "jobTags", deserialize_with = "or_default")]
    pub tags: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PlanInfo {
    #[serde(rename = "nodeName")]
    pub name: Option<String>,
    #[serde(rename = "simpleString")]
    pub text: Option<String>,
    #[serde(deserialize_with = "or_default")]
    pub children: Vec<PlanInfo>,
    #[serde(deserialize_with = "or_default")]
    pub metrics: Vec<MetricInfo>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct MetricInfo {
    #[serde(deserialize_with = "or_default")]
    pub name: String,
    #[serde(rename = "accumulatorId", deserialize_with = "or_default")]
    pub id: i64,
    #[serde(rename = "metricType", deserialize_with = "or_default")]
    pub kind: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SqlPlanUpdate {
    #[serde(rename = "executionId", deserialize_with = "or_default")]
    pub id: i64,
    #[serde(rename = "physicalPlanDescription")]
    pub plan_description: Option<String>,
    /// `None` for a plan that Spark can't draw.
    #[serde(rename = "sparkPlanInfo", deserialize_with = "graph")]
    pub graph: Option<Graph>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SqlMetrics {
    #[serde(rename = "executionId", deserialize_with = "or_default")]
    pub id: i64,
    #[serde(rename = "sqlPlanMetrics", deserialize_with = "or_default")]
    pub metrics: Vec<MetricInfo>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SqlEnd {
    #[serde(rename = "executionId", deserialize_with = "or_default")]
    pub id: i64,
    #[serde(deserialize_with = "or_default")]
    pub time: i64,
    #[serde(rename = "errorMessage")]
    pub error: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct DriverUpdates {
    #[serde(rename = "executionId", deserialize_with = "or_default")]
    pub id: i64,
    /// Accumulator ID and value.
    #[serde(rename = "accumUpdates", deserialize_with = "or_default")]
    pub updates: Vec<(i64, i64)>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryStarted {
    #[serde(default, deserialize_with = "or_default")]
    pub id: String,
    #[serde(default, deserialize_with = "or_default")]
    pub run_id: String,
    pub name: Option<String>,
    /// Spark 2 logs none, and Spark 4.4 then does not show the query.
    pub timestamp: Option<String>,
}

/// A report about one batch of a streaming query.
#[derive(Debug)]
pub struct QueryProgress {
    pub run_id: String,
    /// JSON, as it is in the log.
    pub report: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryTerminated {
    #[serde(default, deserialize_with = "or_default")]
    pub run_id: String,
    pub exception: Option<String>,
}

/// Events of Spark 2.0 have no run ID and no progress. Spark's listener fails on them, and the
/// replay goes on.
fn parse_streaming(name: &str, line: &str) -> Result<Option<Event>> {
    #[derive(Deserialize)]
    struct Progress<'a> {
        #[serde(borrow)]
        progress: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Run {
        run_id: Option<String>,
    }
    Ok(match name {
        "QueryStartedEvent" => Some(read(line)?)
            .filter(|e: &QueryStarted| !e.run_id.is_empty())
            .map(Event::QueryStarted),
        "QueryProgressEvent" => {
            let Some(report) = read::<Progress>(line)?.progress else { return Ok(None) };
            let report = report.get().to_owned();
            let Run { run_id } = serde_json::from_str(&report)?;
            run_id.map(|run_id| Event::QueryProgress(QueryProgress { run_id, report }))
        }
        "QueryTerminatedEvent" => Some(read(line)?)
            .filter(|e: &QueryTerminated| !e.run_id.is_empty())
            .map(Event::QueryTerminated),
        _ => None,
    })
}

/// A server through which clients run queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Server {
    Connect = 0,
    Thrift = 1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientStep {
    SessionStarted,
    SessionClosed,
    Started,
    /// To this state.
    Changed(&'static str),
    Closed,
}

/// What a client did. The two servers have events of their own with nearly the same fields.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ClientEvent {
    #[serde(alias = "jobTag", alias = "id", deserialize_with = "or_default")]
    pub key: String,
    #[serde(deserialize_with = "or_default")]
    pub operation_id: String,
    #[serde(deserialize_with = "or_default")]
    pub session_id: String,
    #[serde(alias = "eventTime", alias = "startTime", alias = "finishTime", alias = "closeTime")]
    #[serde(deserialize_with = "or_default")]
    pub time: i64,
    pub user_id: Option<String>,
    pub user_name: Option<String>,
    #[serde(deserialize_with = "or_default")]
    pub ip: String,
    #[serde(alias = "statementText", deserialize_with = "or_default")]
    pub statement: String,
    #[serde(rename = "sparkSessionTags", deserialize_with = "or_default")]
    pub tags: BTreeSet<String>,
    #[serde(rename = "groupId", deserialize_with = "or_default")]
    pub group: String,
    #[serde(alias = "errorMessage", alias = "errorMsg", deserialize_with = "or_default")]
    pub error: String,
    #[serde(rename = "executionPlan", deserialize_with = "or_default")]
    pub plan: String,
}

impl ClientEvent {
    pub fn user(&self) -> &str {
        self.user_id.as_ref().or(self.user_name.as_ref()).map_or("", |user| user)
    }
}

fn parse_client(server: Server, name: &str, line: &str) -> Result<Option<Event>> {
    let step = match name {
        "SessionStarted" | "SessionCreated" => ClientStep::SessionStarted,
        "SessionClosed" => ClientStep::SessionClosed,
        "OperationStarted" | "OperationStart" => ClientStep::Started,
        "OperationAnalyzed" | "OperationParsed" => ClientStep::Changed("COMPILED"),
        "OperationReadyForExecution" => ClientStep::Changed("READY"),
        "OperationCanceled" => ClientStep::Changed("CANCELED"),
        "OperationTimeout" => ClientStep::Changed("TIMEDOUT"),
        "OperationFailed" | "OperationError" => ClientStep::Changed("FAILED"),
        "OperationFinished" | "OperationFinish" => ClientStep::Changed("FINISHED"),
        "OperationClosed" => ClientStep::Closed,
        _ => return Ok(None),
    };
    let mut event: Box<ClientEvent> = read(line)?;
    if (server, step) == (Server::Thrift, ClientStep::Started) {
        event.user_name.get_or_insert_with(|| "UNKNOWN".into());
    }
    Ok(Some(Event::Client(server, step, event)))
}

/// Turns the plan into its graph here, as events are read in parallel.
fn graph<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Graph>, D::Error> {
    Ok(Option::<PlanInfo>::deserialize(deserializer)?.and_then(|plan| Graph::new(&plan)))
}

/// Reads an event. Like Spark, this ignores text after its JSON.
fn read<'a, T: Deserialize<'a>>(line: &'a str) -> serde_json::Result<T> {
    T::deserialize(&mut serde_json::Deserializer::from_str(line))
}

/// Reads an event that has a plan.
fn with_plan<'a, T: Deserialize<'a>>(line: &'a str) -> Result<T> {
    Ok(deep(line, |json| T::deserialize(serde_stacker::Deserializer::new(json)))?)
}

fn parse_sql(name: &str, line: &str) -> Result<Option<Event>> {
    Ok(Some(match name {
        "SQLExecutionStart" => Event::SqlStart(with_plan(line)?),
        "SQLAdaptiveExecutionUpdate" => Event::SqlPlanUpdate(with_plan(line)?),
        "SQLAdaptiveSQLMetricUpdates" => Event::SqlMetrics(read(line)?),
        "SQLExecutionEnd" => Event::SqlEnd(read(line)?),
        "DriverAccumUpdates" => Event::DriverUpdates(read(line)?),
        _ => return Ok(None),
    }))
}

#[derive(Deserialize)]
struct Name {
    #[serde(rename = "Event")]
    event: String,
}

/// Returns `None` for events the replay ignores. They must still be JSON.
pub fn parse(line: &str) -> Result<Option<Event>> {
    let event = parse_known(line)?;
    if event.is_none() {
        read::<IgnoredAny>(line)?;
    }
    Ok(event)
}

/// Spark puts the name first, so it is read cheaply.
fn parse_known(line: &str) -> Result<Option<Event>> {
    const PREFIX: &str = "{\"Event\":\"";
    let name = match line.strip_prefix(PREFIX) {
        Some(rest) => Cow::Borrowed(rest.split('"').next().unwrap_or_default()),
        None => Cow::Owned(read::<Name>(line)?.event),
    };
    if let Some(name) = name.strip_prefix("org.apache.spark.sql.") {
        const CONNECT: &str = "connect.service.SparkListenerConnect";
        const THRIFT: &str = "hive.thriftserver.ui.SparkListenerThriftServer";
        return if let Some(name) = name.strip_prefix("execution.ui.SparkListener") {
            parse_sql(name, line)
        } else if let Some(name) = name.strip_prefix("streaming.StreamingQueryListener$") {
            parse_streaming(name, line)
        } else if let Some(name) = name.strip_prefix(CONNECT) {
            parse_client(Server::Connect, name, line)
        } else if let Some(name) = name.strip_prefix(THRIFT) {
            parse_client(Server::Thrift, name, line)
        } else {
            Ok(None)
        };
    }
    if name == "SparkFastHistoryEnd" {
        return Ok(Some(Event::WriterEnd(read(line)?)));
    }
    // Newer events have the full class name.
    let name = name.strip_prefix("org.apache.spark.scheduler.").unwrap_or(&name);
    let Some(name) = name.strip_prefix("SparkListener") else { return Ok(None) };
    Ok(Some(match name {
        "TaskStart" => Event::TaskStart(read(line)?),
        "TaskEnd" => Event::TaskEnd(read(line)?),
        "LogStart" => Event::LogStart(read(line)?),
        "ApplicationStart" => Event::AppStart(read(line)?),
        "ApplicationEnd" => Event::AppEnd(read(line)?),
        "EnvironmentUpdate" => Event::Environment(read(line)?),
        "ResourceProfileAdded" => Event::ResourceProfile(read(line)?),
        "ExecutorAdded" => Event::ExecutorAdded(read(line)?),
        "ExecutorRemoved" => Event::ExecutorRemoved(read(line)?),
        "ExecutorBlacklisted" | "ExecutorExcluded" | "NodeBlacklisted" | "NodeExcluded" => {
            Event::Excluded(read(line)?, true)
        }
        "ExecutorUnblacklisted" | "ExecutorUnexcluded" | "NodeUnblacklisted" | "NodeUnexcluded" => {
            Event::Excluded(read(line)?, false)
        }
        "ExecutorBlacklistedForStage"
        | "ExecutorExcludedForStage"
        | "NodeBlacklistedForStage"
        | "NodeExcludedForStage" => Event::ExcludedForStage(read(line)?),
        "BlockManagerAdded" => Event::BlockManagerAdded(read(line)?),
        "BlockUpdated" => Event::BlockUpdated(read(line)?),
        "UnpersistRDD" => Event::Unpersist(read(line)?),
        "MiscellaneousProcessAdded" => Event::ProcessAdded(read(line)?),
        "ExecutorMetricsUpdate" => Event::MetricsUpdate(read(line)?),
        "StageExecutorMetrics" => Event::StageMetrics(read(line)?),
        "JobStart" => Event::JobStart(read(line)?),
        "JobEnd" => Event::JobEnd(read(line)?),
        "StageSubmitted" => Event::StageSubmitted(read(line)?),
        "StageCompleted" => Event::StageCompleted(read(line)?),
        _ => return Ok(None),
    }))
}
