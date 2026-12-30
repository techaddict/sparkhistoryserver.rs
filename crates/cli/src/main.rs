use anyhow::{Context, Error, Result, bail, ensure};
use rustix::fs::statfs;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_api::library::{keep_apart, keep_out};
use shs_api::settings::Settings as ApiSettings;
use shs_api::{caught, report};
use shs_format::columns::{METRICS, TASK_ID, metric};
use shs_format::container::{BlockKind, FILE_NAME, HIDDEN, Reader, is_kept};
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
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Semaphore;
use tokio::sync::oneshot::Sender;

/// How often the server looks for new logs, as Spark's.
const INTERVAL: Duration = Duration::from_secs(10);
/// Where Spark's server looks for event logs without a setting.
const LOGS: &str = "file:/tmp/spark-events";
/// Without the setting for the port, or for the address of the machine that Spark's scripts use too.
const PORT: i32 = 18080;
const HOST: &str = "127.0.0.1";
/// How often the server checks whether it has converted all logs, to say so.
const READY: Duration = Duration::from_millis(100);
/// How many requests can wait for conversions at once, if there can be enough open files.
const MOST_WAITS: usize = 1000;

/// What `serve` needs besides the settings of the pages.
struct Serve {
    logs: Folders,
    store: Place,
    address: String,
    written: Option<Place>,
    interval: Duration,
    /// How long after its last change an event log is deleted. `None` for never.
    delete_after: Option<Duration>,
}

const USAGE: &str = "usage:
  shs convert <event log> <output folder>
  shs bench <output folder>
  shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]
  shs --properties-file <file> serve [address]
The last form takes the folders and the port from the settings spark.history.fs.logDirectory,
spark.fasthistory.store and spark.history.ui.port, and the address of this machine from SPARK_LOCAL_IP.
Put --properties-file <file> first to use the settings of Spark's history server for its limits and
pages, such as spark.ui.retainedJobs, and to reach S3, such as spark.hadoop.fs.s3a.endpoint. Event
logs and history files can be on a disk, on S3 (s3a://bucket/folder), or on HDFS. For HDFS, set
HADOOP_CONF_DIR.";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut args: Vec<_> = args.iter().map(String::as_str).collect();
    let mut text = String::new();
    if let ["--properties-file", file, ..] = args[..] {
        let bytes = std::fs::read(file).with_context(|| format!("read {file}"))?;
        text = String::from_utf8_lossy(&bytes).into_owned();
        args.drain(..2);
    }
    let limits = Limits::from_properties(&text)?;
    let settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
    let all = Properties::parse(&text)?;
    let storage = Storage::new(all.under("spark.hadoop."));
    match args[..] {
        ["convert", log, out] => run_convert(&storage.place(log)?, Path::new(out), &limits),
        ["bench", dir] => run_bench(&storage.place(dir)?),
        ["serve", ref given @ ..] if given.len() < 4 => {
            run_serve(serve_settings(given, &all, &storage)?, &limits, settings)
        }
        _ => bail!("{USAGE}"),
    }
}

fn run_convert(log: &Place, out: &Path, limits: &Limits) -> Result<()> {
    // It would count in place of the new one, and can be all that is left of a deleted log.
    for file in Place::from(out).list().unwrap_or_default() {
        ensure!(
            !is_kept(&file.name),
            "{} has {}, of a server that deletes event logs. Give another folder",
            out.display(),
            file.name.display()
        );
    }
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
    // Those that Spark dropped, which no page reads.
    let hidden: Option<Stages> = reader.message(BlockKind::Stages, HIDDEN, 0)?;
    let stages = [stages.stages, hidden.unwrap_or_default().stages].concat();
    println!("open {}: {open:.1} ms ({} stages)", app.id, stages.len());

    let stage = stages.iter().max_by_key(|s| s.num_complete_tasks).context("no stages")?;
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

/// Takes what is not given from the settings.
fn serve_settings(given: &[&str], all: &Properties, storage: &Storage) -> Result<Serve> {
    // Without a value it is as if it wasn't there, for a file that includes another one.
    let folder = |name| all.text(name).filter(|dir| !dir.is_empty());
    let (logs, store, address) = match given {
        [logs, store, address @ ..] => (Some(logs), Some(*store), address.first()),
        address => (None, folder("spark.fasthistory.store"), address.first()),
    };
    let store =
        store.context("spark.fasthistory.store, the folder for history files, is not set")?;
    let logs = match logs {
        Some(logs) => Folders::one(storage.place(logs)?)?,
        None => {
            let logs = all.text("spark.history.fs.logDirectory").unwrap_or(LOGS);
            let logs = logs.split(',').map(str::trim).filter(|address| !address.is_empty());
            let logs =
                logs.map(|address| Ok((storage.place_in_spark(address)?, address.to_owned())));
            let names = all.text("spark.history.fs.logDirectory.names");
            Folders::new(logs.collect::<Result<_>>()?, names)?
        }
    };
    let address = match address {
        Some(address) => address.to_string(),
        None => {
            let host = std::env::var("SPARK_LOCAL_IP").ok().filter(|host| !host.is_empty());
            let port = all.number("spark.history.ui.port", PORT)?;
            let port = u16::try_from(port)
                .ok()
                .with_context(|| format!("spark.history.ui.port is {port}, which is no port"))?;
            let host = host.unwrap_or_else(|| HOST.to_owned());
            // Java takes an address of IPv6 with and without brackets.
            let host = host.trim_start_matches('[').trim_end_matches(']');
            if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
        }
    };
    let after = "spark.fasthistory.deleteEventLogsAfter";
    let deletes = folder(after).is_some_and(|after| after != "never");
    if let Some(time) = folder(after).filter(|time| deletes && *time != "0") {
        // Spark takes a time without a unit in seconds. Someone who writes 7 can mean days.
        ensure!(
            !time.ends_with(|c: char| c.is_ascii_digit()),
            "{after} is {time}. Add a unit: {time}d or {time}s"
        );
    }
    if all.flag("spark.history.fs.cleaner.enabled", false)? {
        report("spark.history.fs.cleaner.enabled has no effect here: old jobs are kept");
    }
    if all.flag("spark.history.ui.acls.enable", false)? {
        report("spark.history.ui.acls.enable has no effect here: everyone can see all jobs");
    }
    Ok(Serve {
        logs,
        store: storage.place(store)?,
        address,
        written: folder("spark.fasthistory.dir").map(|dir| storage.place(dir)).transpose()?,
        interval: all.time("spark.history.fs.update.interval", INTERVAL)?,
        delete_after: deletes.then(|| all.time(after, Duration::ZERO)).transpose()?,
    })
}

fn run_serve(
    Serve { logs, store, address, written, interval, delete_after }: Serve,
    limits: &Limits,
    (api, mut web): (ApiSettings, WebSettings),
) -> Result<()> {
    // Spark also takes this from the environment, where YARN puts it.
    web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
    if let Some(after) = delete_after {
        ensure!(
            !store.local().is_some_and(is_in_memory),
            "{store} is in memory, so the jobs would be lost with the next start of this machine. Choose \
             another folder for history files, or don't set spark.fasthistory.deleteEventLogsAfter"
        );
        let hours = after.as_secs_f64() / 3600.0;
        report(&format!(
            "event logs are deleted {hours} hours after they last changed, once converted"
        ));
    }
    if let Some(dir) = &written {
        keep_apart(&store, dir)?;
    }
    // Spark's scripts set it.
    web.log_dir = std::env::var("SPARK_LOG_DIR").ok().filter(|dir| !dir.is_empty());
    keep_out(&store, &logs)?;
    // On S3 and HDFS most of the threads only wait.
    let remote = store.local().is_none() || logs.iter().any(|logs| logs.place.local().is_none());
    let keeper = Keeper::new(logs, store, written, limits, api, report)?;
    let keeper = Arc::new(keeper);
    // The other files are for everyone else, for the conversions and for the looks.
    let waits = Arc::new(Semaphore::new((open_files() / 4).clamp(1, MOST_WAITS)));
    let (settings, clock) = (Arc::new(web), Clock::system());
    let server = Server { keeper: keeper.clone(), settings, clock, waits };
    tokio::runtime::Runtime::new()?.block_on(async {
        let listener = tokio::net::TcpListener::bind(&address)
            .await
            .with_context(|| format!("listen on {address}"))?;
        say(&format!("listening on http://{}", listener.local_addr()?));
        let (failed, failure) = tokio::sync::oneshot::channel();
        // One is only for logs that someone waits for, and starts more threads for them.
        for asked in [true].into_iter().chain(vec![false; if remote { 4 } else { 2 }]) {
            let keeper = keeper.clone();
            std::thread::spawn(move || keeper.convert_forever(asked));
        }
        let looking = keeper.clone();
        std::thread::spawn(move || look(&looking, interval, failed));
        if let Some(after) = delete_after {
            let keeper = keeper.clone();
            std::thread::spawn(move || {
                loop {
                    std::thread::sleep(interval.max(READY));
                    keeper.delete_logs(after);
                }
            });
        }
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

/// Whether the folder is on a disk that is none, as `/dev/shm` and often `/tmp`. When it is not there yet,
/// this is about the one above it.
fn is_in_memory(folder: &Path) -> bool {
    let folder = std::path::absolute(folder).unwrap_or_else(|_| folder.to_owned());
    let found = folder.ancestors().find_map(|folder| statfs(folder).ok());
    // From Linux's `magic.h`: tmpfs and ramfs.
    found.is_some_and(|found| [0x0102_1994, 0x8584_58f6].contains(&(found.f_type as u32)))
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
