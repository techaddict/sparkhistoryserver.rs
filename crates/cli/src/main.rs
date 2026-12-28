use anyhow::{Context, Result, bail, ensure};
use shs_api::library::{Library, keep_apart};
use shs_api::settings::Settings as ApiSettings;
use shs_api::{caught, report};
use shs_format::columns::{METRICS, TASK_ID, metric};
use shs_format::container::{BlockKind, FILE_NAME, Reader};
use shs_format::place::Place;
use shs_format::proto::{App, Stages};
use shs_format::tasks::TaskBlock;
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use shs_replay::properties::Properties;
use shs_storage::Storage;
use shs_web::Site;
use shs_web::server::{Current, serve};
use shs_web::settings::Settings as WebSettings;
use shs_web::text::Clock;
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

/// How often Spark's history server looks for new logs too.
const REFRESH: Duration = Duration::from_secs(10);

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
    let (mut written, mut hadoop) = (None, HashMap::new());
    let (mut limits, mut settings) =
        (Limits::default(), (ApiSettings::default(), WebSettings::default()));
    if let ["--properties-file", file, ..] = args[..] {
        let text = std::fs::read(file).with_context(|| format!("read {file}"))?;
        let text = String::from_utf8_lossy(&text);
        limits = Limits::from_properties(&text)?;
        settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
        let all = Properties::parse(&text)?;
        written = all.text("spark.fasthistory.dir").map(str::to_owned);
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
            run_serve(&logs, &store, address, &limits, settings, written)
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
) -> Result<()> {
    // Spark also takes this from the environment, where YARN puts it.
    web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
    if let Some(dir) = &written {
        keep_apart(store, dir)?;
    }
    let start = Instant::now();
    let mut library = Library::open(logs, store, limits, report)?.with_settings(api);
    let watched = written.is_some();
    if let Some(dir) = written {
        library = library.with_written(&dir);
        library.refresh(report)?;
    }
    let seconds = start.elapsed().as_secs_f64();
    say(&format!("{} applications ready in {seconds:.1} s", library.len()));
    let site = Current::new(Site { library, settings: web, clock: Clock::system() });
    if watched {
        let site = site.clone();
        std::thread::spawn(move || refresh(&site));
    }
    tokio::runtime::Runtime::new()?.block_on(async {
        let listener = tokio::net::TcpListener::bind(address).await?;
        say(&format!("listening on http://{}", listener.local_addr()?));
        serve(listener, site).await
    })
}

/// Like `println`, but the server also starts when nobody reads this.
fn say(text: &str) {
    let _ = writeln!(std::io::stdout(), "{text}");
}

/// Shows what our Spark plugin writes, also while the applications run.
fn refresh(site: &Current) {
    let mut last = None;
    loop {
        std::thread::sleep(REFRESH);
        let problem = look(site, |library| library.refresh(report)).err();
        // The storage can be away for a while, so this says it once.
        if let Some(problem) = problem.as_ref().filter(|_| problem != last) {
            report(problem);
        }
        last = problem;
    }
}

/// When this fails, everyone still gets what there was before, and the next look can go well.
fn look(site: &Current, refresh: impl FnOnce(&mut Library) -> Result<()>) -> Result<(), String> {
    let work = || {
        let mut next = Site::clone(&site.get());
        refresh(&mut next.library)?;
        site.set(next);
        Ok(())
    };
    caught(work).map_err(|error| format!("{error:#}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_look_that_panics_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let library = Library::open(dir.path(), &store, &Limits::default(), report).unwrap();
        let settings = WebSettings::default();
        let site = Current::new(Site { library, settings, clock: Clock::system() });
        let set = |library: &mut Library, to| {
            library.scanned = to;
            Ok(())
        };
        look(&site, |library| set(library, 1)).unwrap();
        let error = look(&site, |library| {
            set(library, 2)?;
            panic!("odd {}", "file")
        });
        assert!(error.unwrap_err().ends_with("odd file"));
        assert_eq!(site.get().library.scanned, 1);
        look(&site, |library| set(library, 3)).unwrap();
        assert_eq!(site.get().library.scanned, 3);
    }
}
