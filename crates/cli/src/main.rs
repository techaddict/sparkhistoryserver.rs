use anyhow::{Context, Error, Result, bail, ensure};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_api::library::keep_apart;
use shs_api::settings::Settings as ApiSettings;
use shs_api::{caught, report};
use shs_format::columns::{METRICS, TASK_ID, metric};
use shs_format::container::{BlockKind, FILE_NAME, Reader};
use shs_format::place::{Place, is_not_found};
use shs_format::proto::{App, Stages};
use shs_format::tasks::TaskBlock;
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use shs_replay::properties::Properties;
use shs_storage::Storage;
use shs_web::server::{Server, serve};
use shs_web::settings::Settings as WebSettings;
use shs_web::text::Clock;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Semaphore;
use tokio::sync::oneshot::Sender;

/// How often the server looks for new logs, as Spark's.
const INTERVAL: Duration = Duration::from_secs(10);
/// How often the server checks whether it has converted all logs, to say so.
const READY: Duration = Duration::from_millis(100);
/// How many requests can wait for conversions at once, if there can be enough open files.
const MOST_WAITS: usize = 1000;

const USAGE: &str = "usage:
  shs convert <event log> <output folder>
  shs bench <output folder>
  shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]
Put --properties-file <file> first to use the settings of Spark's history server for its limits and
pages, such as spark.ui.retainedJobs, and to reach S3, such as spark.hadoop.fs.s3a.endpoint. Event
logs and history files can be on a disk, on S3 (s3a://bucket/folder), or on HDFS. For HDFS, set
HADOOP_CONF_DIR.";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut args: Vec<_> = args.iter().map(String::as_str).collect();
    let (mut written, mut hadoop, mut interval) = (None, HashMap::new(), INTERVAL);
    let (mut limits, mut settings) =
        (Limits::default(), (ApiSettings::default(), WebSettings::default()));
    if let ["--properties-file", file, ..] = args[..] {
        let text = std::fs::read(file).with_context(|| format!("read {file}"))?;
        let text = String::from_utf8_lossy(&text);
        limits = Limits::from_properties(&text)?;
        settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
        let all = Properties::parse(&text)?;
        written = all.text("spark.fasthistory.dir").map(str::to_owned);
        interval = all.time("spark.history.fs.update.interval", INTERVAL)?;
        hadoop = all.under("spark.hadoop.");
        args.drain(..2);
    }
    let storage = Storage::new(hadoop);
    let written = written.map(|dir| storage.place(&dir)).transpose()?;
    match args[..] {
        ["convert", log, out] => run_convert(&storage.place(log)?, Path::new(out), &limits),
        ["bench", dir] => run_bench(&storage.place(dir)?),
        ["serve", logs, store, ref address @ ..] if address.len() < 2 => {
            let address = address.first().unwrap_or(&"127.0.0.1:18080");
            let (logs, store) = (storage.place(logs)?, storage.place(store)?);
            run_serve(&logs, &store, address, &limits, settings, written, interval)
        }
        _ => bail!("{USAGE}"),
    }
}

fn run_convert(log: &Place, out: &Path, limits: &Limits) -> Result<()> {
    let start = Instant::now();
    let stats = convert(&EventLog::find(log)?, out, limits)?;
    if let Some(stopped) = &stats.stopped {
        eprintln!("the rest was not read: {stopped}");
    }
    let seconds = start.elapsed().as_secs_f64();
    let size = std::fs::metadata(out.join(FILE_NAME))?.len() as f64;
    println!(
        "{} tasks, {} events, {:.2} GB of JSON",
        stats.tasks,
        stats.events,
        stats.bytes as f64 / 1e9
    );
    println!("converted in {seconds:.1} s ({:.0} MB/s)", stats.bytes as f64 / 1e6 / seconds);
    println!("app.shs is {:.1} MB", size / 1e6);
    Ok(())
}

/// Times what a page needs: opening the job, then one sorted page of its largest stage.
fn run_bench(dir: &Place) -> Result<()> {
    let start = Instant::now();
    let reader = Reader::open(dir)?;
    let app: App = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
    let stages: Stages = reader.message(BlockKind::Stages, 0, 0)?.context("no stages block")?;
    let open = start.elapsed().as_secs_f64() * 1e3;
    println!("open {}: {open:.1} ms ({} stages)", app.id, stages.stages.len());

    let stage = stages.stages.iter().max_by_key(|s| s.num_complete_tasks).context("no stages")?;
    let start = Instant::now();
    let (id, attempt) = (stage.stage_id as u64, stage.attempt_id as u64);
    let block = TaskBlock::read(|kind, a, b| reader.read(kind, a, b), id, attempt)?;
    let block = block.context("no tasks")?;
    ensure!(block.rows() > 0, "the largest stage has no tasks");
    let rows = block.page(METRICS + metric::GC_TIME as u32, TASK_ID, true, 0, 20)?;
    for column in block.column_ids() {
        std::hint::black_box((block.column(column)?, &rows));
    }
    let page = start.elapsed().as_secs_f64() * 1e3;
    println!("sorted page of {} tasks: {page:.1} ms", block.rows());
    Ok(())
}

fn run_serve(
    logs: &Place,
    store: &Place,
    address: &str,
    limits: &Limits,
    (api, mut web): (ApiSettings, WebSettings),
    written: Option<Place>,
    interval: Duration,
) -> Result<()> {
    // Spark also takes this from the environment, where YARN puts it.
    web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
    if let Some(dir) = &written {
        keep_apart(store, dir)?;
    }
    // Spark's scripts set it.
    web.log_dir = std::env::var("SPARK_LOG_DIR").ok().filter(|dir| !dir.is_empty());
    let keeper =
        Keeper::new(Folders::one(logs.clone())?, store.clone(), written, limits, api, report)?;
    let keeper = Arc::new(keeper);
    // The other files are for everyone else, for the conversions and for the looks.
    let waits = Arc::new(Semaphore::new((open_files() / 4).clamp(1, MOST_WAITS)));
    let (settings, clock) = (Arc::new(web), Clock::system());
    let server = Server { keeper: keeper.clone(), settings, clock, waits };
    tokio::runtime::Runtime::new()?.block_on(async {
        let listener = tokio::net::TcpListener::bind(address).await?;
        say(&format!("listening on http://{}", listener.local_addr()?));
        let (failed, failure) = tokio::sync::oneshot::channel();
        // One is only for logs that someone waits for, and starts more threads for them. On S3 and
        // HDFS the others mostly wait.
        let remote = logs.local().is_none() || store.local().is_none();
        for asked in [true].into_iter().chain(vec![false; if remote { 4 } else { 2 }]) {
            let keeper = keeper.clone();
            std::thread::spawn(move || keeper.convert_forever(asked));
        }
        let looking = keeper.clone();
        std::thread::spawn(move || look(&looking, interval, failed));
        let mut stop = signal(SignalKind::terminate())?;
        let done = tokio::select! {
            done = serve(listener, server) => done,
            Ok(error) = failure => Err(error),
            _ = tokio::signal::ctrl_c() => Ok(()),
            _ = stop.recv() => Ok(()),
        };
        keeper.stop();
        // Without waiting for what is converted now. The next start does it again.
        match done {
            Ok(()) => std::process::exit(0),
            Err(error) => {
                report(&format!("Error: {error:#}"));
                std::process::exit(1)
            }
        }
    })
}

/// How many files we may have open, after raising that as far as we can. Each connection is one, and
/// the usual limit of 1,024 is for programs that can't have more.
fn open_files() -> usize {
    let limit = getrlimit(Resource::Nofile);
    let raised = Rlimit { current: limit.maximum, ..limit };
    let limit = if setrlimit(Resource::Nofile, raised).is_ok() { raised } else { limit };
    limit.current.map_or(usize::MAX, |files| files as usize)
}

/// Like `println`, but the server also starts when nobody reads this.
fn say(text: &str) {
    shs_api::messages::tell(text, std::io::stdout());
}

/// Looks for new logs and files of our Spark plugin until the process ends. Only when the first look
/// finds no folder of event logs, this ends the server.
fn look(keeper: &Keeper, interval: Duration, failed: Sender<Error>) {
    let start = Instant::now();
    let mut failed = Some(failed);
    let mut last = None;
    let mut ready = false;
    let mut next = start;
    loop {
        if next <= Instant::now() {
            let problem = caught(|| keeper.look()).err();
            // A bug would show up each time, so this says it once.
            let text = problem.as_ref().map(|problem| format!("{problem:#}"));
            if let Some(problem) = problem {
                if is_not_found(&problem)
                    && let Some(failed) = failed.take()
                {
                    let _ = failed.send(problem);
                    return;
                }
                if text != last {
                    report(text.as_deref().unwrap_or_default());
                }
            }
            last = text;
            failed = None;
            next = Instant::now() + interval.max(READY);
        }
        let library = keeper.library();
        if !ready && library.scanned.is_some() && library.in_work() == 0 {
            ready = true;
            let seconds = start.elapsed().as_secs_f64();
            say(&format!("{} applications ready in {seconds:.1} s", library.len()));
        }
        let left = next.saturating_duration_since(Instant::now());
        std::thread::sleep(if ready { left } else { left.min(READY) });
    }
}
