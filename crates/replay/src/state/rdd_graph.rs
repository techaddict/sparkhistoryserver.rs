//! The graph of a stage's RDDs, after `RDDOperationGraph` in Spark.
use crate::events::{RddInfo, Scope, StageInfo, StorageLevel};
use shs_format::proto::{GraphEdge, RddCluster, RddGraph, RddNode};
use std::collections::{HashMap, HashSet};

/// Clusters while the graph is built. The first one is the stage.
#[derive(Default)]
struct Clusters {
    all: Vec<RddCluster>,
    /// Positions of the clusters inside each one.
    children: Vec<Vec<usize>>,
    /// Those that are in another cluster. Each is in one only, even if the log says otherwise, or
    /// the clusters would not form a tree.
    placed: HashSet<usize>,
    by_id: HashMap<String, usize>,
}

impl Clusters {
    fn add(&mut self, id: String, name: String) -> usize {
        self.all.push(RddCluster { id, name, ..Default::default() });
        self.children.push(Vec::new());
        self.all.len() - 1
    }

    fn of_scope(&mut self, scope: &Scope) -> usize {
        if let Some(cluster) = self.by_id.get(&scope.id) {
            return *cluster;
        }
        let cluster = self.add(scope.id.clone(), scope.name.replace('\n', "\\n"));
        self.by_id.insert(scope.id.clone(), cluster);
        cluster
    }

    fn place(&mut self, cluster: usize, parent: usize) {
        if self.placed.insert(cluster) {
            self.children[parent].push(cluster);
        }
    }

    /// Finds the innermost cluster of an RDD, and puts it and those around it in place.
    fn place_scopes(&mut self, scope: &Scope) -> usize {
        let mut scopes = vec![scope];
        while let Some(parent) = scopes.last().and_then(|scope| scope.parent.as_deref()) {
            scopes.push(parent);
        }
        let mut parent = 0;
        for scope in scopes.into_iter().rev() {
            let cluster = self.of_scope(scope);
            self.place(cluster, parent);
            parent = cluster;
        }
        parent
    }

    fn take(&mut self, cluster: usize) -> RddCluster {
        let children = std::mem::take(&mut self.children[cluster]);
        let clusters = children.into_iter().map(|child| self.take(child)).collect();
        RddCluster { clusters, ..std::mem::take(&mut self.all[cluster]) }
    }
}

pub fn build(stage: &StageInfo) -> RddGraph {
    let mut rdds: Vec<&RddInfo> = stage.rdds.iter().collect();
    rdds.sort_by_key(|rdd| rdd.id);
    let ids: HashSet<i32> = rdds.iter().map(|rdd| rdd.id).collect();
    let attempt = match stage.attempt {
        0 => String::new(),
        attempt => format!(" (attempt {attempt})"),
    };
    let mut clusters = Clusters::default();
    clusters.add(format!("stage_{}", stage.id), format!("Stage {}{attempt}", stage.id));
    let mut graph = RddGraph::default();
    for rdd in rdds {
        for parent in &rdd.parents {
            let edge = GraphEdge { from_id: (*parent).into(), to_id: rdd.id.into() };
            match ids.contains(parent) {
                true => graph.edges.push(edge),
                false => graph.incoming_edges.push(edge),
            }
        }
        let cluster = rdd.scope.as_ref().map_or(0, |scope| clusters.place_scopes(scope));
        clusters.all[cluster].nodes.push(RddNode {
            id: rdd.id,
            name: rdd.name.clone(),
            cached: rdd.level != StorageLevel::NONE,
            barrier: rdd.barrier,
            callsite: rdd.callsite.clone(),
            output_level: rdd.output_level.clone().unwrap_or_else(|| "DETERMINATE".into()),
        });
    }
    graph.root = Some(clusters.take(0));
    graph
}
