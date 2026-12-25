//! The graph of a stage's RDDs, after `RDDOperationGraph` in Spark.
use crate::events::{RddInfo, StageInfo, StorageLevel};
use anyhow::Result;
use prost::Message;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::proto::{GraphEdge, RddCluster, RddGraph, RddGraphs, RddNode};
use std::collections::{BTreeSet, HashMap, HashSet};

/// The size of a block before compression. Reading a graph takes in all of its block.
const BLOCK_BYTES: usize = 1 << 20;

/// The graphs of all stages.
#[derive(Default)]
pub struct Graphs {
    /// The checksum of each stage's latest graph.
    checksums: HashMap<i32, u32>,
    /// Those not in the file yet.
    waiting: RddGraphs,
    waiting_bytes: usize,
    /// Stages whose graph Spark would not have.
    pub dropped: BTreeSet<i32>,
}

impl Graphs {
    /// Call when a job starts, for each of its stages.
    pub fn add(&mut self, stage: &StageInfo, writer: &mut Writer) -> Result<()> {
        self.dropped.remove(&stage.id);
        let graph = build(stage).encode_to_vec();
        // Many jobs can share a stage, so keep its graph only if it is new.
        let checksum = crc32c::crc32c(&graph);
        if self.checksums.insert(stage.id, checksum) != Some(checksum) {
            self.waiting_bytes += graph.len();
            self.waiting.graphs.insert(stage.id, graph);
        }
        if self.waiting_bytes >= BLOCK_BYTES {
            self.write(writer)?;
        }
        Ok(())
    }

    /// Writes the graphs that wait.
    pub fn write(&mut self, writer: &mut Writer) -> Result<()> {
        let graphs = std::mem::take(&mut self.waiting);
        self.waiting_bytes = 0;
        if graphs.graphs.is_empty() {
            return Ok(());
        }
        let keys: Vec<_> = graphs.graphs.keys().map(|&stage| (stage as u64, 0)).collect();
        writer.replace_all(BlockKind::RddGraph, &keys, &pack(&graphs)?)
    }
}

fn build(stage: &StageInfo) -> RddGraph {
    let mut rdds: Vec<&RddInfo> = stage.rdds.iter().collect();
    rdds.sort_by_key(|rdd| rdd.id);
    let ids: HashSet<i32> = rdds.iter().map(|rdd| rdd.id).collect();
    let attempt = match stage.attempt {
        0 => String::new(),
        attempt => format!(" (attempt {attempt})"),
    };
    let mut graph = RddGraph::default();
    graph.clusters.push(RddCluster {
        id: format!("stage_{}", stage.id),
        name: format!("Stage {}{attempt}", stage.id),
        ..Default::default()
    });
    let mut by_scope = HashMap::new();
    for rdd in rdds {
        for parent in &rdd.parents {
            let edge = GraphEdge { from_id: (*parent).into(), to_id: rdd.id.into() };
            match ids.contains(parent) {
                true => graph.edges.push(edge),
                false => graph.incoming_edges.push(edge),
            }
        }
        let mut cluster = 0;
        for scope in rdd.scopes.iter().rev() {
            // A scope stays where it was first, even if the log has it elsewhere too, or the
            // clusters would not form a tree.
            cluster = *by_scope.entry(scope.id.as_str()).or_insert_with(|| {
                graph.clusters.push(RddCluster {
                    id: scope.id.clone(),
                    name: scope.name.replace('\n', "\\n"),
                    nodes: Vec::new(),
                    parent: cluster as u32,
                });
                graph.clusters.len() - 1
            });
        }
        graph.clusters[cluster].nodes.push(RddNode {
            id: rdd.id,
            name: rdd.name.clone(),
            cached: rdd.level != StorageLevel::NONE,
            barrier: rdd.barrier,
            callsite: rdd.callsite.clone(),
            output_level: rdd.output_level.clone().unwrap_or_else(|| "DETERMINATE".into()),
        });
    }
    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn rdd(id: i32, scope: Value, barrier: bool) -> Value {
        json!({
            "RDD ID": id, "Name": "numbers", "Number of Partitions": 1, "Barrier": barrier,
            "Storage Level": {"Use Disk": false, "Use Memory": false, "Deserialized": false, "Replication": 1},
            "Scope": scope.to_string(),
        })
    }

    #[test]
    fn puts_rdds_in_their_scopes() {
        let outer = json!({"id": "1", "name": "two\nlines"});
        let inner = json!({"id": "2", "name": "map", "parent": outer});
        // Scope 1 is around scope 2 already, so it does not move into it.
        let repeated = json!({"id": "1", "name": "again", "parent": inner});
        let stage = json!({
            "Stage ID": 7, "Stage Attempt ID": 2, "Stage Name": "count", "Number of Tasks": 1,
            "RDD Info": [rdd(5, inner.clone(), true), rdd(6, repeated, false)],
        });
        let graph = build(&serde_json::from_value(stage).unwrap());
        let clusters: Vec<_> = (graph.clusters.iter())
            .map(|c| {
                let nodes: Vec<_> = c.nodes.iter().map(|node| (node.id, node.barrier)).collect();
                (c.id.as_str(), c.name.as_str(), c.parent, nodes)
            })
            .collect();
        let expected = [
            ("stage_7", "Stage 7 (attempt 2)", 0, vec![]),
            ("1", "two\\nlines", 0, vec![(6, false)]),
            ("2", "map", 1, vec![(5, true)]),
        ];
        assert_eq!(clusters, expected);
    }
}
