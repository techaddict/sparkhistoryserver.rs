//! Counts what an event log and its history file hold, by ways that share no code with the
//! conversion, except for what unpacks a log. The log may only be deleted when both are the same.
use crate::limits::{LINE_SETTING, MAX_LINE};
use crate::log::{self, EventLog};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use shs_format::container::{BlockKind, HIDDEN, Reader, Writer, unpack};
use shs_format::proto::{App, Jobs, Stages};
use shs_format::tasks::TaskBlock;
use std::collections::HashSet;
use std::fmt;
use std::io::{BufRead, BufReader, Read};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// How many applications started. More than one in a log is odd.
    pub applications: u64,
    /// A number that starts twice counts twice, as the file only has the last one.
    pub jobs: u64,
    /// Attempts of stages that a job has or that were submitted. Not only the submitted ones, because
    /// Spark can submit a stage without a time, and then the file doesn't tell.
    pub stages: u64,
    /// Attempts of tasks that were started.
    pub tasks: u64,
}

impl fmt::Display for Counts {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        let Self { applications, jobs, stages, tasks } = self;
        write!(out, "{applications} applications, {jobs} jobs, {stages} stages and {tasks} tasks")
    }
}

/// The event is at the start of a line, so this much is enough to know it.
const START: usize = 64;

/// The ID and the attempt.
type StageKey = (i32, i32);

#[derive(Deserialize)]
struct Stage {
    #[serde(rename = "Stage ID")]
    id: i32,
    /// Not in logs of Spark 1.0.
    #[serde(rename = "Stage Attempt ID")]
    attempt: Option<i32>,
}

impl Stage {
    fn key(&self) -> StageKey {
        (self.id, self.attempt.unwrap_or(0))
    }
}

#[derive(Deserialize)]
struct Job {
    /// Not in logs before Spark 1.2.
    #[serde(rename = "Stage Infos")]
    stages: Option<Vec<Stage>>,
    #[serde(rename = "Stage IDs")]
    stage_ids: Vec<i32>,
}

#[derive(Deserialize)]
struct Submitted {
    #[serde(rename = "Stage Info")]
    stage: Stage,
}

/// Like Spark, this ignores text after the event.
fn parse<'a, T: Deserialize<'a>>(line: &'a [u8]) -> Result<T> {
    let event = T::deserialize(&mut serde_json::Deserializer::from_slice(line));
    event.context("an event about stages can't be read")
}

/// Fails for a line that the conversion left out, which `made` from the history file tells. The counts
/// can be the same without it.
pub fn in_log(log: &EventLog, made: &App) -> Result<Counts> {
    if log.folder.is_some() {
        // Spark deletes the files that it made a compacted one of, but can be stopped before that.
        // They have more than the compacted one, and nobody read them.
        let all = log.all_files()?;
        let events = all.iter().filter(|(file, _)| file.name().starts_with("events_")).count();
        let all_read = events == log.files.len();
        ensure!(all_read, "{} has files that are not read, as another replaces them", log.path);
    }
    let max_line = made.limits.get(LINE_SETTING).map_or(MAX_LINE, |limit| *limit as usize);
    let mut counts = Counts::default();
    let (mut stages, mut submitted) = (HashSet::<StageKey>::new(), HashSet::new());
    for file in &log.files {
        let mut lines = BufReader::with_capacity(1 << 20, log::open(file, false)?);
        let mut start = Vec::with_capacity(START);
        loop {
            start.clear();
            let read = lines.by_ref().take(START as u64).read_until(b'\n', &mut start);
            if read.with_context(|| format!("read {file}"))? == 0 {
                break;
            }
            let has = |event: &[u8]| {
                start
                    .strip_prefix(b"{\"Event\":\"SparkListener")
                    .is_some_and(|rest| rest.starts_with(event))
            };
            counts.applications += u64::from(has(b"ApplicationStart\""));
            counts.tasks += u64::from(has(b"TaskStart\""));
            let (is_job, is_stage) = (has(b"JobStart\""), has(b"StageSubmitted\""));
            if (is_job || is_stage) && start.last() != Some(&b'\n') {
                let mut rest = lines.by_ref().take(max_line as u64);
                rest.read_until(b'\n', &mut start).with_context(|| format!("read {file}"))?;
            }
            let mut len = start.len();
            if start.last() != Some(&b'\n') {
                len += lines.skip_until(b'\n').with_context(|| format!("read {file}"))?;
            }
            // The last line can be without its end. This may be a byte too strict for that one, and for
            // one with a `\r`.
            let is_long = len > max_line + 1 || (len > max_line && lines.fill_buf()?.is_empty());
            ensure!(!is_long, "{file} has a line of more than {max_line} bytes");
            if is_job {
                counts.jobs += 1;
                let job: Job = parse(&start)?;
                match job.stages {
                    Some(of_job) => stages.extend(of_job.iter().map(Stage::key)),
                    None => stages.extend(job.stage_ids.into_iter().map(|id| (id, 0))),
                }
            }
            if is_stage {
                let key = parse::<Submitted>(&start)?.stage.key();
                stages.insert(key);
                // Spark 1.0 has no numbers for the attempts, so the file only has the last one.
                counts.stages += u64::from(!submitted.insert(key));
            }
        }
    }
    counts.stages += stages.len() as u64;
    Ok(counts)
}

/// What a history file has, to tell whether another one of the same application lacks some of it.
pub struct Has {
    jobs: HashSet<i32>,
    stages: HashSet<StageKey>,
    tasks: u64,
}

impl Has {
    fn new(tasks: u64) -> Self {
        Self { jobs: HashSet::new(), stages: HashSet::new(), tasks }
    }

    fn add(&mut self, jobs: Option<Jobs>, stages: Option<Stages>) {
        self.jobs.extend(jobs.unwrap_or_default().jobs.iter().map(|job| job.job_id));
        let stages = stages.unwrap_or_default().stages.into_iter();
        self.stages.extend(stages.map(|stage| (stage.stage_id, stage.attempt_id)));
    }

    pub fn of(file: &Reader) -> Result<Self> {
        let mut tasks = 0;
        // Not by the stages, as a log can have tasks of a stage that it doesn't have.
        for (stage, attempt) in file.keys(BlockKind::Tasks) {
            let block = TaskBlock::read(|kind, a, b| file.read(kind, a, b), stage, attempt)?;
            tasks += block.map_or(0, |block| block.rows() as u64);
        }
        let mut has = Self::new(tasks);
        for key in [0, HIDDEN] {
            has.add(
                file.message(BlockKind::Jobs, key, 0)?,
                file.message(BlockKind::Stages, key, 0)?,
            );
        }
        Ok(has)
    }

    /// Of a file that is all but complete.
    pub(crate) fn written(file: &mut Writer, tasks: u64) -> Result<Self> {
        let mut has = Self::new(tasks);
        for key in [0, HIDDEN] {
            let jobs = file.read(BlockKind::Jobs, key, 0)?.map(|all| unpack(&all)).transpose()?;
            let stages =
                file.read(BlockKind::Stages, key, 0)?.map(|all| unpack(&all)).transpose()?;
            has.add(jobs, stages);
        }
        Ok(has)
    }

    pub fn lacks_some_of(&self, other: &Self) -> bool {
        !other.jobs.is_subset(&self.jobs)
            || !other.stages.is_subset(&self.stages)
            || self.tasks < other.tasks
    }
}

/// Also reads every block of the file, so that a damaged one is an error. So is a file for which
/// the log was not read to its end.
pub fn in_file(file: &Reader) -> Result<Counts> {
    file.check()?;
    let app: App = file.message(BlockKind::App, 0, 0)?.context("no application block")?;
    ensure!(
        app.stopped_known,
        "an earlier version made it. Delete it, so that the log is converted again"
    );
    ensure!(app.stopped.is_empty(), "the rest of the events was not read: {}", app.stopped);
    let Has { jobs, stages, tasks } = Has::of(file)?;
    Ok(Counts { applications: 1, jobs: jobs.len() as u64, stages: stages.len() as u64, tasks })
}
