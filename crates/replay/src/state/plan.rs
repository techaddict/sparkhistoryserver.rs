//! The graph of a SQL plan, after `SparkPlanGraph` in Spark.
use crate::events::PlanInfo;
use shs_format::proto::{GraphEdge, PlanMetric, PlanNode, SqlDetail};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};

#[derive(Debug, Default, Clone)]
pub struct Graph {
    /// Children of a cluster are in the cluster.
    pub nodes: Vec<PlanNode>,
    pub edges: Vec<GraphEdge>,
}

impl Graph {
    /// `None` for a plan that Spark can't draw, because a node lacks the child it must have.
    pub fn new(plan: &PlanInfo) -> Option<Self> {
        let mut builder = Builder::default();
        builder.hash(plan);
        builder.add(plan, None, None)?;
        Some(builder.graph)
    }

    /// The one saved with a query.
    pub fn of(detail: &SqlDetail) -> Option<Self> {
        let (nodes, edges) = (detail.nodes.clone(), detail.edges.clone());
        detail.has_graph.then_some(Self { nodes, edges })
    }

    /// Every node, with a cluster after its children.
    fn all_nodes(&self) -> impl Iterator<Item = &PlanNode> {
        self.nodes.iter().flat_map(|node| node.children.iter().chain([node]))
    }

    /// The type of each metric, by accumulator ID.
    pub fn types(&self) -> impl Iterator<Item = (i64, &str)> {
        let metrics = self.all_nodes().flat_map(|node| &node.metrics);
        metrics.map(|metric| (metric.accumulator_id, metric.metric_type.as_str()))
    }
}

#[derive(Default, Clone)]
struct Builder<'a> {
    graph: Graph,
    next_id: i64,
    /// Of every node of the plan, with all below it. Large plans have thousands of nodes that only
    /// differ further down, so comparing them one by one takes too long.
    hashes: HashMap<*const PlanInfo, u64>,
    /// The nodes that a later part of the plan can use again, by their plan. Plans that look the
    /// same are the same.
    reusable: HashMap<Same<'a>, i64>,
}

#[derive(Clone)]
struct Same<'a> {
    plan: &'a PlanInfo,
    hash: u64,
}

impl PartialEq for Same<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash && same(self.plan, other.plan)
    }
}

impl Eq for Same<'_> {}

impl Hash for Same<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
    }
}

/// Compares plans as Spark does: by name, text and children.
fn same(a: &PlanInfo, b: &PlanInfo) -> bool {
    a.name == b.name
        && a.text == b.text
        && a.children.len() == b.children.len()
        && a.children.iter().zip(&b.children).all(|(a, b)| same(a, b))
}

impl<'a> Builder<'a> {
    fn hash(&mut self, plan: &PlanInfo) -> u64 {
        let mut hasher = DefaultHasher::new();
        (&plan.name, &plan.text).hash(&mut hasher);
        for child in &plan.children {
            self.hash(child).hash(&mut hasher);
        }
        let hash = hasher.finish();
        self.hashes.insert(plan, hash);
        hash
    }

    fn same(&self, plan: &'a PlanInfo) -> Same<'a> {
        Same { plan, hash: self.hashes[&std::ptr::from_ref(plan)] }
    }

    /// `parent` is a node ID, and `cluster` a position in the graph's nodes.
    fn add(
        &mut self,
        plan: &'a PlanInfo,
        parent: Option<i64>,
        cluster: Option<usize>,
    ) -> Option<()> {
        let name = plan.name.as_deref()?;
        let child = plan.children.first();
        let known = |plan| self.reusable.get(&self.same(plan)).copied();
        match name {
            _ if name.starts_with("WholeStageCodegen") => {
                let node = self.node(plan);
                self.graph.nodes.push(PlanNode { is_cluster: true, ..node });
                self.add(child?, parent, Some(self.graph.nodes.len() - 1))
            }
            "InputAdapter" | "TableCacheQueryStage" | "ResultQueryStage" => {
                self.add(child?, parent, None)
            }
            "BroadcastQueryStage" | "ShuffleQueryStage" => match known(child?) {
                Some(node) => self.edge(node, parent?),
                None => self.add(child?, parent, None),
            },
            "Subquery" if cluster.is_some() => self.add(plan, parent, None),
            "Subquery" if known(plan).is_some() => {
                let edge = GraphEdge { from_id: known(plan)?, to_id: parent? };
                if !self.graph.edges.contains(&edge) {
                    self.graph.edges.push(edge);
                }
                Some(())
            }
            "ReusedSubquery" => self.add(child?, parent, cluster),
            "ReusedExchange" if known(child?).is_some() => self.edge(known(child?)?, parent?),
            _ => {
                let node = self.node(plan);
                let id = node.id;
                match cluster {
                    Some(cluster) => self.graph.nodes[cluster].children.push(node),
                    None => self.graph.nodes.push(node),
                }
                if name.contains("Exchange") || name == "Subquery" {
                    self.reusable.insert(self.same(plan), id);
                }
                if let Some(parent) = parent {
                    self.edge(id, parent);
                }
                plan.children.iter().try_for_each(|child| self.add(child, Some(id), cluster))
            }
        }
    }

    fn edge(&mut self, from_id: i64, to_id: i64) -> Option<()> {
        self.graph.edges.push(GraphEdge { from_id, to_id });
        Some(())
    }

    fn node(&mut self, plan: &PlanInfo) -> PlanNode {
        let id = self.next_id;
        self.next_id += 1;
        let metrics = plan.metrics.iter().map(|metric| PlanMetric {
            name: metric.name.clone(),
            accumulator_id: metric.id,
            metric_type: metric.kind.clone(),
        });
        PlanNode {
            id,
            name: plan.name.clone().unwrap_or_default(),
            desc: plan.text.clone(),
            metrics: metrics.collect(),
            is_cluster: false,
            children: Vec::new(),
        }
    }
}
