//! The graph of a SQL plan, after `SparkPlanGraph` in Spark.
use crate::events::PlanInfo;
use shs_format::proto::{GraphEdge, PlanMetric, PlanNode, SqlDetail};
use std::collections::HashMap;

#[derive(Default)]
pub struct Graph {
    /// Children of a cluster are in the cluster.
    pub nodes: Vec<PlanNode>,
    pub edges: Vec<GraphEdge>,
}

impl Graph {
    /// `None` for a plan that Spark can't draw, because a node lacks the child it must have.
    pub fn new(plan: &PlanInfo) -> Option<Self> {
        let mut builder = Builder::default();
        builder.add(plan, None, None)?;
        Some(builder.graph)
    }

    /// The one saved with a query.
    pub fn of(detail: &SqlDetail) -> Option<Self> {
        let (nodes, edges) = (detail.nodes.clone(), detail.edges.clone());
        detail.has_graph.then_some(Self { nodes, edges })
    }

    /// Every node, with a cluster after its children.
    pub fn all_nodes(&self) -> impl Iterator<Item = &PlanNode> {
        self.nodes.iter().flat_map(|node| node.children.iter().chain([node]))
    }
}

#[derive(Default)]
struct Builder<'a> {
    graph: Graph,
    next_id: i64,
    /// The nodes that a later part of the plan can use again, by their plan. Plans that look the
    /// same are the same.
    reusable: HashMap<Same<'a>, i64>,
}

/// Compares plans as Spark does: by name, text and children.
struct Same<'a>(&'a PlanInfo);

impl PartialEq for Same<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.name == other.0.name
            && self.0.text == other.0.text
            && self.0.children.len() == other.0.children.len()
            && self.0.children.iter().zip(&other.0.children).all(|(a, b)| Same(a) == Same(b))
    }
}

impl Eq for Same<'_> {}

impl std::hash::Hash for Same<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.text.hash(state);
    }
}

impl<'a> Builder<'a> {
    /// `parent` is a node ID, and `cluster` a position in the graph's nodes.
    fn add(
        &mut self,
        plan: &'a PlanInfo,
        parent: Option<i64>,
        cluster: Option<usize>,
    ) -> Option<()> {
        let name = plan.name.as_deref()?;
        let child = plan.children.first();
        let known = |plan| self.reusable.get(&Same(plan)).copied();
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
                    self.reusable.insert(Same(plan), id);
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
