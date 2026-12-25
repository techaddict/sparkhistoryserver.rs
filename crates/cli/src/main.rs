use anyhow::{Context, Result, bail, ensure};
use shs_api::library::Library;
use shs_format::columns::{METRICS, TASK_ID, metric};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Stages};
use shs_format::tasks::TaskBlock;
use shs_replay::convert::convert;
use shs_replay::log::EventLog;
use std::path::Path;
use std::time::Instant;

const USAGE: &str = "usage:
  shs convert <event log> <output folder>
  shs bench <output folder>
  shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["convert", log, out] => run_convert(Path::new(log), Path::new(out)),
        ["bench", dir] => run_bench(Path::new(dir)),
        ["serve", logs, store] => run_serve(logs, store, "127.0.0.1:18080"),
        ["serve", logs, store, address] => run_serve(logs, store, address),
        _ => bail!("{USAGE}"),
    }
}

fn run_convert(log: &Path, out: &Path) -> Result<()> {
    let start = Instant::now();
    let stats = convert(&EventLog::find(log)?, out)?;
    if let Some(stopped) = &stats.stopped {
        eprintln!("the rest was not read: {stopped}");
    }
    let seconds = start.elapsed().as_secs_f64();
    let size = std::fs::metadata(out.join("app.shs"))?.len() as f64;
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
fn run_bench(dir: &Path) -> Result<()> {
    let start = Instant::now();
    let reader = Reader::open(dir)?;
    let app: App = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
    let stages: Stages = reader.message(BlockKind::Stages, 0, 0)?.context("no stages block")?;
    let open = start.elapsed().as_secs_f64() * 1e3;
    println!("open {}: {open:.1} ms ({} stages)", app.id, stages.stages.len());

    let stage = stages.stages.iter().max_by_key(|s| s.num_complete_tasks).context("no stages")?;
    let start = Instant::now();
    let (id, attempt) = (stage.stage_id as u64, stage.attempt_id as u64);
    let bytes = reader.read(BlockKind::Tasks, id, attempt)?.context("no tasks")?;
    let block = TaskBlock::parse(bytes)?;
    ensure!(block.rows() > 0, "the largest stage has no tasks");
    let rows = block.page(METRICS + metric::GC_TIME as u32, TASK_ID, true, 0, 20)?;
    for column in block.column_ids() {
        std::hint::black_box((block.column(column)?, &rows));
    }
    let page = start.elapsed().as_secs_f64() * 1e3;
    println!("sorted page of {} tasks: {page:.1} ms", block.rows());
    Ok(())
}

fn run_serve(logs: &str, store: &str, address: &str) -> Result<()> {
    let start = Instant::now();
    let library =
        Library::open(Path::new(logs), Path::new(store), |problem| eprintln!("{problem}"))?;
    let seconds = start.elapsed().as_secs_f64();
    println!("{} applications ready in {seconds:.1} s", library.len());
    tokio::runtime::Runtime::new()?.block_on(async {
        let listener = tokio::net::TcpListener::bind(address).await?;
        println!("listening on http://{}/api/v1", listener.local_addr()?);
        shs_api::server::serve(listener, library).await
    })
}
