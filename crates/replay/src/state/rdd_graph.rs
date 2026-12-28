//! The graph of a stage's RDDs, after `RDDOperationGraph` in Spark.
use super::shared::Shared;
use crate::events::{RddInfo, StageInfo, StorageLevel};
use anyhow::Result;
use prost::Message;
use shs_format::container::{BlockKind, Writer};
use shs_format::proto::{GraphEdge, RddCluster, RddGraph, RddNode};
use std::collections::{BTreeSet, HashMap, HashSet};

/// The graphs of all stages.
#[derive(Clone)]
pub struct Graphs {
    /// The checksum of each stage's latest graph.
    checksums: HashMap<i32, u32>,
    blocks: Shared,
    /// Stages whose graph Spark would not have.
    pub dropped: BTreeSet<i32>,
}

impl Default for Graphs {
    fn default() -> Self {
        let blocks = Shared::new(BlockKind::RddGraph);
        Self { checksums: HashMap::new(), blocks, dropped: BTreeSet::new() }
    }
}

impl Graphs {
    /// Call when a job starts, for each of its stages.
    pub fn add(&mut self, stage: &StageInfo, most_roots: i32, writer: &mut Writer) -> Result<()> {
        self.dropped.remove(&stage.id);
        let graph = build(stage, most_roots).encode_to_vec();
        // Many jobs can share a stage, so keep its graph only if it is new.
        let checksum = crc32c::crc32c(&graph);
        if self.checksums.insert(stage.id, checksum) != Some(checksum) {
            self.blocks.add(stage.id.into(), graph, writer)?;
        }
        Ok(())
    }

    /// Forgets the graph of a stage if Spark would not have it.
    pub fn forget(&mut self, stage: i32, writer: &mut Writer) {
        if self.dropped.remove(&stage) {
            self.checksums.remove(&stage);
            self.blocks.remove(stage.into(), writer);
        }
    }

    /// Writes the graphs that wait.
    pub fn write(&mut self, writer: &mut Writer) -> Result<()> {
        self.blocks.write(writer)
    }
}

fn build(stage: &StageInfo, most_roots: i32) -> RddGraph {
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
    let mut roots = 0;
    let mut dropped = HashSet::new();
    for rdd in rdds {
        let shown = if rdd.parents.is_empty() {
            roots += 1;
            roots <= most_roots
        } else {
            rdd.parents.iter().any(|parent| !dropped.contains(parent))
        };
        if !shown {
            dropped.insert(rdd.id);
        }
        for parent in rdd.parents.iter().filter(|parent| shown && !dropped.contains(*parent)) {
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
        if !shown {
            continue;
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
        let graph = build(&serde_json::from_value(stage).unwrap(), 9);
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

    #[test]
    fn shows_a_limited_number_of_rdds_without_a_parent() {
        let mut rdds: Vec<Value> =
            (0..6).map(|id| rdd(id, json!({"id": "1", "name": "s"}), false)).collect();
        // 3 comes from 0 and 1, 4 from 1, and 5 from 4.
        for (id, parents) in [(3, json!([0, 1])), (4, json!([1])), (5, json!([4]))] {
            rdds[id]["Parent IDs"] = parents;
        }
        let stage = json!({
            "Stage ID": 7, "Stage Attempt ID": 0, "Stage Name": "count", "Number of Tasks": 1,
            "RDD Info": rdds,
        });
        let graph = build(&serde_json::from_value(stage).unwrap(), 1);
        let nodes: Vec<i32> = graph.clusters[1].nodes.iter().map(|node| node.id).collect();
        assert_eq!(nodes, [0, 3]);
        let edges: Vec<_> = graph.edges.iter().map(|edge| (edge.from_id, edge.to_id)).collect();
        assert_eq!(edges, [(0, 3)]);
    }
}
