//! "DAG Visualization": the RDDs of a stage as text for `spark-dag-viz.js`, after Spark's
//! `RDDOperationGraph`.
use crate::layout::tooltip_link;
use crate::text::{escape, escape_java, text};
use maud::{Markup, html};
use shs_format::proto::{RddCluster, RddGraph, RddNode};
use std::fmt::Write;

const JOB_HELP: &str = "Shows a graph of stages executed for this job, each of which can contain
       multiple RDD operations (e.g. map() and filter()), and of RDDs inside each operation
       (shown as dots).";
const STAGE_HELP: &str =
    "Shows a graph of RDD operations in this stage, and RDDs inside each one. A stage can run
       multiple operations (e.g. two map() functions) if they can be pipelined. Some operations
       also create multiple RDDs internally. Cached RDDs are shown in green.
    ";

/// The graphs of a job's stages, or of one stage, each with whether the job skipped it.
pub fn show(graphs: &[(RddGraph, bool)], for_job: bool) -> Markup {
    let (id, help) = match for_job {
        true => ("job-dag-viz", JOB_HELP),
        false => ("stage-dag-viz", STAGE_HELP),
    };
    html! {
        div {
            span #(id).expand-dag-viz data-forjob=(for_job) {
                span."expand-dag-viz-arrow arrow-closed" {} " "
                (tooltip_link("DAG Visualization", help))
            }
            #dag-viz-graph {}
            #dag-viz-metadata.d-none { @for (graph, skipped) in graphs {
                (metadata(graph, *skipped))
            } }
        }
    }
}

fn metadata(graph: &RddGraph, skipped: bool) -> Markup {
    let order = nested_order(&graph.clusters);
    let nodes = || order.iter().flat_map(|(at, _)| &graph.clusters[*at].nodes);
    let mut rank = vec![0; order.len()];
    order.iter().enumerate().for_each(|(place, (at, _))| rank[*at] = place);
    // Spark collects these from the clusters around them.
    let inner = graph.clusters.iter().skip(1);
    let mut barriers: Vec<_> = inner.filter(|cluster| is_barrier(cluster)).collect();
    barriers.sort_by_key(|cluster| rank[cluster.parent as usize]);
    let id = graph.clusters.first().map_or("", |stage| &stage.id);
    let mut label = graph.clusters.first().map(label).unwrap_or_default();
    if skipped && !label.contains("skipped") {
        label.push_str(" (skipped)");
    }
    html! {
        .stage-metadata stage-id=(id.replace("stage_", "")) skipped=(label.contains("skipped")) {
            .dot-file { (text(&dot_file(graph, &order, label))) }
            @for edge in &graph.incoming_edges {
                .incoming-edge { (edge.from_id) "," (edge.to_id) }
            }
            @for node in nodes().filter(|node| node.cached) { .cached-rdd { (node.id) } }
            @for cluster in barriers { .barrier-rdd { (plain_id(&cluster.id)) } }
            @for node in nodes().filter(|node| node.output_level == "INDETERMINATE") {
                .indeterminate-rdd { (node.id) }
            }
        }
    }
}

fn label(cluster: &RddCluster) -> String {
    let mode = if is_barrier(cluster) { "\n(barrier mode)" } else { "" };
    format!("{}{mode}", cluster.name)
}

/// Whether all tasks of the cluster start together.
fn is_barrier(cluster: &RddCluster) -> bool {
    cluster.nodes.iter().any(|node| node.barrier)
}

/// The clusters with the nested ones right after the one they are in, and how many end after each.
fn nested_order(clusters: &[RddCluster]) -> Vec<(usize, usize)> {
    let mut inside = vec![Vec::new(); clusters.len()];
    for (at, cluster) in clusters.iter().enumerate().skip(1) {
        inside[cluster.parent as usize].push(at);
    }
    let mut order: Vec<(usize, usize)> = Vec::with_capacity(clusters.len());
    let mut open = 0;
    let mut waiting: Vec<_> = clusters.first().map(|_| (0, 0)).into_iter().collect();
    while let Some((at, depth)) = waiting.pop() {
        if let Some(last) = order.last_mut() {
            last.1 = open - depth;
        }
        open = depth + 1;
        order.push((at, 0));
        waiting.extend(inside[at].iter().rev().map(|child| (*child, depth + 1)));
    }
    if let Some(last) = order.last_mut() {
        last.1 = open;
    }
    order
}

/// `stage` is the label of the outermost cluster.
fn dot_file(graph: &RddGraph, order: &[(usize, usize)], stage: String) -> String {
    let mut out = String::from("digraph G {\n");
    let mut line = |text: std::fmt::Arguments| {
        out.write_fmt(text).and_then(|()| out.write_char('\n')).expect("a string takes all text");
    };
    for (at, ends) in order {
        let cluster = &graph.clusters[*at];
        let (prefix, label) = match at {
            0 => ("graph_", &stage),
            _ => ("cluster_", &label(cluster)),
        };
        if *at == 0 {
            line(format_args!("  id=\"graph_{}\";", plain_id(&cluster.id.replace("stage_", ""))));
        }
        let id = format!("{prefix}{}", plain_id(&cluster.id));
        line(format_args!("subgraph \"{id}\" {{"));
        line(format_args!("  id=\"{id}\";"));
        line(format_args!("  isCluster=\"true\";"));
        line(format_args!("  label=\"{}\";", escape_java(label)));
        for node in &cluster.nodes {
            line(format_args!("  {};", dot_node(node)));
        }
        for _ in 0..*ends {
            line(format_args!("}}"));
        }
    }
    for edge in &graph.edges {
        line(format_args!("  {}->{};", edge.from_id, edge.to_id));
    }
    out.push('}');
    out
}

fn dot_node(node: &RddNode) -> String {
    let id = node.id;
    let level = match node.output_level.as_str() {
        "INDETERMINATE" => " [Indeterminate]",
        "UNORDERED" => " [Unordered]",
        _ => "",
    };
    // The browser takes the label as HTML.
    let label = format!(
        "{} [{id}]{}{}{level}<br>{}",
        escape(&node.name),
        if node.cached { " [Cached]" } else { "" },
        if node.barrier { " [Barrier]" } else { "" },
        escape(&node.callsite)
    );
    format!("{id} [id=\"node_{id}\" labelType=\"html\" label=\"{}\"]", escape_java(&label))
}

/// The scripts use the ID in a selector.
fn plain_id(id: &str) -> String {
    let mut out = String::with_capacity(id.len());
    for c in id.chars() {
        match c {
            'A'..='Z' | 'a'..='z' | '0'..='9' | '_' | '-' => out.push(c),
            _ => out.push('_'),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster(id: &str, parent: u32) -> RddCluster {
        RddCluster { id: id.into(), name: id.into(), nodes: Vec::new(), parent }
    }

    #[test]
    fn nested_clusters_open_and_close_in_order() {
        let graph = RddGraph {
            clusters: vec![
                cluster("stage_7", 0),
                cluster("a", 0),
                cluster("b", 0),
                cluster("c", 1),
            ],
            ..Default::default()
        };
        let dot = dot_file(&graph, &nested_order(&graph.clusters), String::new());
        let brackets: String = dot
            .lines()
            .filter_map(|line| match line {
                "}" => Some("}".to_owned()),
                line => line.strip_prefix("subgraph \"").map(|id| id.replace("\" ", " ")),
            })
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(brackets, "graph_stage_7 { cluster_a { cluster_c { } } cluster_b { } } }");
    }

    #[test]
    fn thousands_of_levels_are_no_problem() {
        let nested = (1..20_000).map(|at| cluster("x", at - 1));
        let clusters = std::iter::once(cluster("stage_1", 0)).chain(nested).collect();
        let graph = RddGraph { clusters, ..Default::default() };
        let dot = dot_file(&graph, &nested_order(&graph.clusters), String::new());
        assert_eq!(dot.matches('{').count(), dot.matches('}').count());
    }

    #[test]
    fn a_skipped_stage_says_so_last() {
        let node = RddNode { barrier: true, ..Default::default() };
        let stage = RddCluster { nodes: vec![node], ..cluster("stage_1", 0) };
        let graph = RddGraph { clusters: vec![stage], ..Default::default() };
        let shown = metadata(&graph, true).into_string();
        assert!(shown.contains("skipped=\"true\""), "{shown}");
        let label = "label=&quot;stage_1\\n(barrier mode) (skipped)&quot;";
        assert!(shown.contains(label), "{shown}");
    }
}
