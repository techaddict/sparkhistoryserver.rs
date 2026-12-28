//! The plan of a query as a graph, after Spark's `SparkPlanGraph`: text that a script draws, and
//! what it shows about each node.
use crate::text::{escape_java, escape_java_units, escape_json};
use regex::Regex;
use shs_format::proto::{GraphEdge, PlanNode, SqlDetail};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::sync::LazyLock;

const WRITES: &str = "a string takes all text";
const MAX_LABEL: usize = 36;

/// Such as `catalog.schema.table`.
static QUALIFIED_NAME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"[0-9A-Za-z_]\.[0-9A-Za-z_]+\.[0-9A-Za-z_]").expect("the pattern is valid")
});
static CODEGEN_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\([0-9]+\)").expect("the pattern is valid"));

/// The text of each metric by accumulator.
type Values = BTreeMap<i64, String>;

/// In the language of Graphviz.
pub fn dot(detail: &SqlDetail) -> String {
    let values = &detail.metric_values;
    let mut out = String::from("digraph G {\n");
    for node in &detail.nodes {
        match node.is_cluster {
            true => write_cluster(node, values, &mut out),
            false => write_node(node, &mut out),
        }
        out.push('\n');
    }
    // Only the numbers of rows that edges show.
    let rows: HashMap<i64, &String> = all_nodes(detail)
        .filter_map(|node| {
            let rows = node.metrics.iter().find(|one| one.name == "number of output rows")?;
            Some((node.id, values.get(&rows.accumulator_id)?))
        })
        .collect();
    for GraphEdge { from_id, to_id } in &detail.edges {
        write!(out, "  {from_id}->{to_id}").expect(WRITES);
        if let Some(rows) = rows.get(from_id) {
            let rows = escape_java(rows);
            write!(out, " [label=\"{rows}\" labeltooltip=\"{rows} rows\"]").expect(WRITES);
        }
        out.push_str(";\n\n");
    }
    out.push('}');
    out
}

/// Those in a cluster come before it.
fn all_nodes(detail: &SqlDetail) -> impl Iterator<Item = &PlanNode> {
    detail.nodes.iter().flat_map(|node| node.children.iter().chain([node]))
}

/// Spark writes a missing description this way.
fn description(node: &PlanNode) -> &str {
    node.desc.as_deref().unwrap_or("null")
}

fn write_node(node: &PlanNode, out: &mut String) {
    let id = node.id;
    let label = escape_java_units(short_label(&node.name).into_iter());
    let tooltip = escape_java(description(node));
    write!(out, "  {id} [id=\"node{id}\" label=\"{label}\" tooltip=\"{tooltip}\"];").expect(WRITES);
}

fn write_cluster(node: &PlanNode, values: &Values, out: &mut String) {
    let name = CODEGEN_ID.find(&node.name).map_or(node.name.as_str(), |found| found.as_str());
    let duration = node.metrics.iter().find(|metric| metric.name.starts_with("duration"));
    let duration = duration.and_then(|metric| values.get(&metric.accumulator_id));
    let label = match duration {
        Some(duration) => format!("{name} / {}", total(duration)),
        None => name.to_owned(),
    };
    let (label, tooltip) = (escape_java(&label), escape_java(description(node)));
    write!(
        out,
        "\n  subgraph cluster{id} {{\n    isCluster=\"true\";\n    id=\"cluster{id}\";\n    \
         label=\"{label}\";\n    tooltip=\"{tooltip}\";\n    ",
        id = node.id
    )
    .expect(WRITES);
    for (at, child) in node.children.iter().enumerate() {
        if at > 0 {
            out.push_str("    \n");
        }
        write_node(child, out);
    }
    out.push_str("\n  }\n     ");
}

/// The `10.0 s` of `total (min, med, max)\n10.0 s (1.0 s, 2.0 s, 3.0 s)`.
fn total(metric: &str) -> &str {
    let mut lines = metric.split('\n');
    let first = lines.next().unwrap_or_default();
    let line = lines.next().unwrap_or(first).trim();
    line.split('(').next().unwrap_or_default().trim()
}

/// Leaves out the middle of a long name with a table in it.
fn short_label(name: &str) -> Vec<u16> {
    let units: Vec<u16> = name.encode_utf16().collect();
    let has_lines = name.contains(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']);
    if units.len() <= MAX_LABEL || has_lines || !QUALIFIED_NAME.is_match(name) {
        return units;
    }
    let half = (MAX_LABEL - 3) / 2;
    let dots = [u16::from(b'.'); 3];
    [&units[..half], &dots, &units[units.len() - half..]].concat()
}

/// JSON with the name, the description and the metrics of each node.
pub fn details(detail: &SqlDetail) -> String {
    let mut out = String::from("{\n");
    for (at, node) in all_nodes(detail).enumerate() {
        if at > 0 {
            out.push_str(",\n");
        }
        let kind = if node.is_cluster { "cluster" } else { "node" };
        let (name, description) = (escape_json(&node.name), escape_json(description(node)));
        write!(out, "  \"{kind}{}\":{{\"name\":\"{name}\",\"desc\":\"{description}\"", node.id)
            .expect(WRITES);
        let metrics = node.metrics.iter().filter_map(|metric| {
            let value = escape_json(detail.metric_values.get(&metric.accumulator_id)?);
            Some(format!("{{\"name\":\"{}\",\"value\":\"{value}\"}}", escape_json(&metric.name)))
        });
        let metrics: Vec<_> = metrics.collect();
        write!(out, ",\"metrics\":[{}]", metrics.join(",")).expect(WRITES);
        if node.is_cluster {
            let children = node.children.iter().map(|child| format!("\"node{}\"", child.id));
            let children: Vec<_> = children.collect();
            write!(out, ",\"children\":[{}]", children.join(",")).expect(WRITES);
        }
        out.push('}');
    }
    out.push_str("\n}");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_label_can_be_cut_inside_a_character() {
        let name = "Scan jdbc 12345😀 cat.schema.table_name_x_y😀zzzzzzzzzzzzzzz".to_owned();
        let node = PlanNode { name, ..Default::default() };
        let dot = dot(&SqlDetail { nodes: vec![node], ..Default::default() });
        assert!(dot.contains(r#"label="Scan jdbc 12345\uD83D...\uDE00zzzzzzzzzzzzzzz""#), "{dot}");
    }

    #[test]
    fn labels_are_short() {
        let short_label = |name: &str| String::from_utf16(&short_label(name)).unwrap();
        let long = "Scan parquet spark_catalog.default.a_table_with_a_long_name";
        assert_eq!(short_label(long), "Scan parquet spa...with_a_long_name");
        for name in ["Scan parquet a.b.c", "A long name without any table in it at all", ""] {
            assert_eq!(short_label(name), name);
        }
        let lines = format!("{long}\n");
        assert_eq!(short_label(&lines), lines);
    }

    #[test]
    fn a_cluster_shows_its_total_time() {
        assert_eq!(total("total (min, med, max)\n10.0 s (1.0 s, 2.0 s, 3.0 s)"), "10.0 s");
        assert_eq!(total("12 ms"), "12 ms");
        assert_eq!(total(""), "");
    }
}
