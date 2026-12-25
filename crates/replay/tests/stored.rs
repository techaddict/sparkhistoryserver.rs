//! Compares what the REST API does not show with what Spark 4.4 stores for the same logs. See
//! `crates/api/tests/live/README.md`.
use serde::Serialize;
use serde_json::{Map, Value, json, to_value};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, RddGraph, Rdds, Stages};
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::path::Path;

/// `rows` without the ones Spark dropped, and without our own fields.
fn rows(rows: Vec<impl Serialize>, ours: &[&str]) -> Vec<Value> {
    let rows = rows.into_iter().map(|row| to_value(row).unwrap());
    let mut rows: Vec<_> = rows.filter(|row| row["dropped"] != true).collect();
    for row in &mut rows {
        let fields = row.as_object_mut().unwrap();
        fields.retain(|name, _| name != "dropped" && !ours.contains(&name.as_str()));
    }
    rows
}

/// The same shape as in the saved files.
fn stored(reader: &Reader) -> Value {
    fn read<T: prost::Message + Default>(reader: &Reader, kind: BlockKind, key: u64) -> T {
        reader.message(kind, key, 0).unwrap().unwrap_or_default()
    }
    let app: App = read(reader, BlockKind::App, 0);
    let stages: Stages = read(reader, BlockKind::Stages, 0);
    let mut graphs = Map::new();
    for stage in stages.stages.iter().filter(|stage| !stage.dropped) {
        let graph = reader.message::<RddGraph>(BlockKind::RddGraph, stage.stage_id as u64, 0);
        if let Some(graph) = graph.unwrap() {
            graphs.insert(stage.stage_id.to_string(), to_value(graph).unwrap());
        }
    }
    let pools = stages.pools.into_iter().map(|pool| (pool.name, json!(pool.stage_ids)));
    let rdds: Rdds = read(reader, BlockKind::Rdds, 0);
    json!({
        "succeededJobs": app.succeeded_jobs,
        "completedStages": app.completed_stages,
        "graphs": graphs,
        "pools": pools.collect::<Map<_, _>>(),
        "streamBlocks": rows(rdds.stream_blocks, &[]),
    })
}

fn compare(suffix: &str, limits: &Limits) {
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("../api/tests/live");
    let mut count = 0;
    for entry in std::fs::read_dir(tests.join("logs")).unwrap() {
        let log = entry.unwrap().path();
        let name = log.file_stem().unwrap().to_string_lossy();
        let saved = std::fs::read(tests.join(format!("stored/{name}{suffix}.json"))).unwrap();
        let saved: Value = serde_json::from_slice(&saved).unwrap();
        let out = tempfile::tempdir().unwrap();
        convert(&EventLog::find(&log).unwrap(), out.path(), limits).unwrap();
        let found = stored(&Reader::open(out.path()).unwrap());
        for (part, found) in found.as_object().unwrap() {
            assert_eq!(found, &saved[part], "{part} of {name}{suffix}");
        }
        count += 1;
    }
    assert_eq!(count, 7);
}

#[test]
fn what_is_stored_matches_spark() {
    compare("", &Limits::default());
}

#[test]
fn what_is_stored_matches_spark_with_low_limits() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../api/tests/live/limits.conf");
    let limits = Limits::from_properties(&std::fs::read_to_string(file).unwrap()).unwrap();
    compare("-limited", &limits);
}
