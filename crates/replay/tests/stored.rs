//! Compares what the REST API does not show with what Spark 4.4 stores for the same logs. See
//! `crates/api/tests/live/README.md`.
use prost::Message;
use serde::Serialize;
use serde_json::{Map, Value, json, to_value};
use shs_format::container::{BlockKind, Reader, progress_id};
use shs_format::proto::{
    App, ClientTexts, Clients, RddGraph, Rdds, SharedBlock, Stages, StreamingProgress,
    StreamingQueries, StreamingQuery,
};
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

/// The time and batch of each report of a query that Spark still has.
fn reports(reader: &Reader, query: &StreamingQuery, limit: i32) -> Vec<Value> {
    let ids: Vec<_> =
        (0..query.report_blocks).map(|block| progress_id(query.number, block)).collect();
    let mut reports = Vec::new();
    // They are in the file in the order of the log.
    let add = |_, block: StreamingProgress| {
        for report in block.reports {
            let report: Value = serde_json::from_str(&report)?;
            reports.push(json!([report["timestamp"], report["batchId"]]));
        }
        Ok(())
    };
    reader.shared(BlockKind::StreamingProgress, &ids, add).unwrap();
    assert_eq!(reports.len(), query.reports as usize);
    reports.split_off(reports.len().saturating_sub(limit.max(0) as usize))
}

/// The operations with their texts.
fn operations(reader: &Reader, clients: Clients) -> Vec<Value> {
    let kept: Vec<_> = clients.operations.into_iter().filter(|row| !row.dropped).collect();
    let ids: Vec<_> = kept.iter().map(|row| row.texts).collect();
    let cleared: Vec<_> = kept.iter().map(|row| row.only_statement).collect();
    let mut rows = rows(kept, &["id", "queries", "tags", "texts", "onlyStatement"]);
    let add = |at: usize, mut texts: ClientTexts| {
        if cleared[at] {
            texts = ClientTexts { statement: texts.statement, ..Default::default() };
        }
        let texts = to_value(texts).unwrap();
        rows[at].as_object_mut().unwrap().extend(texts.as_object().unwrap().clone());
        Ok(())
    };
    reader.shared(BlockKind::ClientTexts, &ids, add).unwrap();
    rows
}

/// The graph with its clusters inside each other, as Spark has them.
fn tree(graph: RddGraph) -> Value {
    let mut clusters: Vec<_> = (graph.clusters.into_iter())
        .map(|c| (c.parent, json!({"id": c.id, "name": c.name, "nodes": c.nodes, "clusters": []})))
        .collect();
    // Each comes after the one it is in, so the last one is complete.
    while clusters.len() > 1 {
        let (parent, cluster) = clusters.pop().unwrap();
        clusters[parent as usize].1["clusters"].as_array_mut().unwrap().insert(0, cluster);
    }
    json!({"edges": graph.edges, "incomingEdges": graph.incoming_edges, "root": clusters[0].1})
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
        let id = stage.stage_id;
        let block: SharedBlock = read(reader, BlockKind::RddGraph, id as u64);
        let graph = block.messages.get(&id.into());
        if let Some(graph) = graph.filter(|_| !stages.dropped_graphs.contains(&id)) {
            let graph = tree(RddGraph::decode(&graph[..]).unwrap());
            graphs.insert(id.to_string(), graph);
        }
    }
    let pools = stages.pools.into_iter().map(|pool| (pool.name, json!(pool.stage_ids)));
    let queries: StreamingQueries = read(reader, BlockKind::StreamingQueries, 0);
    let limit = app.limits["spark.sql.streaming.ui.retainedProgressUpdates"];
    let kept = queries.queries.iter().filter(|query| !query.dropped && query.reports > 0);
    let kept = kept.map(|query| (query.run_id.clone(), json!(reports(reader, query, limit))));
    let kept: Map<_, _> = kept.collect();
    let thrift: Clients = read(reader, BlockKind::Clients, 1);
    let rdds: Rdds = read(reader, BlockKind::Rdds, 0);
    json!({
        "succeededJobs": app.succeeded_jobs,
        "completedStages": app.completed_stages,
        "graphs": graphs,
        "pools": pools.collect::<Map<_, _>>(),
        "streamingQueries": rows(queries.queries, &["number", "reportBlocks", "reports"]),
        "streamingReports": kept,
        "streamBlocks": rows(rdds.stream_blocks, &[]),
        "thriftSessions": rows(thrift.sessions.clone(), &[]),
        "thriftOperations": operations(reader, thrift),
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
