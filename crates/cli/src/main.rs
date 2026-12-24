use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::Summary;
use shs_format::tasks::TaskBlock;
use shs_replay::{columns, convert::convert};
use std::path::Path;
use std::time::Instant;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["convert", log, out] => run_convert(Path::new(log), Path::new(out)),
        ["bench", dir] => run_bench(Path::new(dir)),
        _ => bail!("usage: shs convert <event log> <output folder> | shs bench <output folder>"),
    }
}

fn run_convert(log: &Path, out: &Path) -> Result<()> {
    let start = Instant::now();
    let stats = convert(log, out)?;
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
    let summary = reader.read(BlockKind::Summary, 0, 0)?.context("no summary block")?;
    let summary = Summary::decode(summary.as_slice())?;
    println!(
        "open job: {:.1} ms ({} stages)",
        start.elapsed().as_secs_f64() * 1e3,
        summary.stages.len()
    );

    let stage = summary.stages.iter().max_by_key(|s| s.completed_tasks).context("no stages")?;
    let start = Instant::now();
    let bytes =
        reader.read(BlockKind::Tasks, stage.stage_id, stage.attempt)?.context("no tasks")?;
    let block = TaskBlock::parse(bytes)?;
    ensure!(block.rows() > 0, "the largest stage has no tasks");
    let rows = block.page(columns::GC_TIME, columns::TASK_ID, true, 0, 20)?;
    for column in columns::all() {
        std::hint::black_box((block.column(column)?, &rows));
    }
    println!(
        "sorted page of {} tasks: {:.1} ms",
        block.rows(),
        start.elapsed().as_secs_f64() * 1e3
    );
    Ok(())
}
