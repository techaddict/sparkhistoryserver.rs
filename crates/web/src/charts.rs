//! The charts of a streaming query, after Spark's `GraphUIData` and `JsCollector`: elements that
//! are empty at first, and a script that draws into them.
use crate::request::Request;
use crate::text::{double, escape_js, java_order};
use maud::{Markup, PreEscaped, html};
use shs_replay::scala_order::mutable_map_order;
use std::collections::BTreeMap;

/// Of one batch, in milliseconds by what they were for.
pub type Durations = BTreeMap<String, i64>;

/// More names in the reports of a query are left out, as each batch has a value for each name. Spark
/// shows them all.
const MOST_LABELS: usize = 1000;

/// Collects the script while the page is written.
pub struct Charts<'a> {
    request: &'a Request<'a>,
    /// The time of the first and of the last batch.
    span: (i64, i64),
    imports: Vec<String>,
    first: Vec<String>,
    then: Vec<String>,
}

/// One value for each batch, by its time.
pub struct Chart<'a> {
    /// The elements are `<name>-timeline` and `<name>-histogram`.
    pub name: &'a str,
    pub values: Vec<(i64, f64)>,
    pub highest: f64,
    pub unit: &'a str,
}

impl<'a> Charts<'a> {
    pub fn new(request: &'a Request, span: (i64, i64)) -> Self {
        Self { request, span, imports: Vec::new(), first: Vec::new(), then: Vec::new() }
    }

    fn import(&mut self, file: &str, function: &str) {
        let line =
            format!("import {{{function}}} from \"{}/static/{file}.js\";", self.request.root);
        if !self.imports.contains(&line) {
            self.imports.push(line);
        }
    }

    /// The name of a new variable.
    fn variable(&mut self, value: &str) -> String {
        let count = self.first.iter().filter(|line| line.starts_with("var ")).count();
        let name = format!("v{}", count + 1);
        self.first.push(format!("var {name} = {value};"));
        name
    }

    /// All variables of a table come before its drawing, so this gives a name for `draw`.
    pub fn add(&mut self, chart: &Chart) -> String {
        let point = |(x, y): &(i64, f64)| format!("{{\"x\": {x}, \"y\": {}}}", double(*y));
        let points: Vec<_> = chart.values.iter().map(point).collect();
        self.variable(&format!("[{}]", points.join(",")))
    }

    /// The elements for the timeline and for the histogram.
    pub fn draw(&mut self, chart: &Chart, variable: &str) -> [Markup; 2] {
        let Chart { name, unit, .. } = chart;
        let ((from, to), highest) = (self.span, double(chart.highest));
        let page = "streaming-page";
        self.import(page, "registerTimeline");
        self.first.push(format!("registerTimeline(0.0, {highest});"));
        self.import(page, "drawTimeline");
        self.then.push(format!(
            "drawTimeline('#{name}-timeline', {variable}, {from}, {to}, 0.0, {highest}, '{unit}');"
        ));
        let values = format!("{variable}.map(function(d) {{ return d.y; }})");
        self.import(page, "registerHistogram");
        self.first.push(format!("registerHistogram({values}, 0.0, {highest});"));
        self.import(page, "drawHistogram");
        self.then.push(format!(
            "drawHistogram('#{name}-histogram', {values}, 0.0, {highest}, '{unit}');"
        ));
        ["timeline", "histogram"].map(|kind| html! { div id={ (name) "-" (kind) } {} })
    }

    /// The parts of each batch on top of each other.
    pub fn draw_areas(
        &mut self,
        name: &str,
        batches: &[(i64, Durations)],
        labels: &[&str],
    ) -> Markup {
        // Without this, a name with `<!--<script>` would hide the rest of the page.
        let escape = |label: &&str| escape_js(label).replace('<', "\\u003C");
        let rows = batches.iter().map(|(time, durations)| {
            let parts = labels
                .iter()
                .map(|label| format!("\"{}\": \"{}\"", escape(label), value(durations, label)));
            let parts: Vec<_> = parts.collect();
            format!("{{x: \"{}\", {}}}", self.request.site.clock.time(*time), parts.join(","))
        });
        let rows: Vec<_> = rows.collect();
        let names: Vec<_> = labels.iter().map(escape).collect();
        let rows = self.variable(&format!("[{}]", rows.join(",")));
        let names = self.variable(&format!("[\"{}\"]", names.join("\",\"")));
        self.import("structured-streaming-page", "drawAreaStack");
        self.then.push(format!("drawAreaStack('#{name}', {names}, {rows})"));
        html! { div id=(name) {} }
    }

    pub fn script(mut self) -> Markup {
        // Spark puts them into a Scala set.
        mutable_map_order(&mut self.imports, |line| line);
        let [imports, first, then] =
            [&self.imports, &self.first, &self.then].map(|lines| lines.join("\n"));
        let script = format!(
            "\n{imports}\n\n$(document).ready(function() {{\n    {first}\n    {then}\n}});"
        );
        html! {
            script type="module" nonce=(self.request.nonce) { (PreEscaped(script)) }
        }
    }
}

/// What any of the batches spent time on.
pub fn labels(batches: &[(i64, Durations)]) -> Vec<&str> {
    let names = batches.iter().flat_map(|(_, durations)| durations.keys().map(String::as_str));
    let mut names: Vec<_> = names.collect();
    names.sort_unstable_by(|a, b| java_order(a, b));
    names.dedup();
    names.truncate(MOST_LABELS);
    names
}

/// As Spark's scripts want it. A batch does not always do everything.
pub fn value(durations: &Durations, label: &str) -> String {
    double(durations.get(label).copied().unwrap_or_default() as f64)
}
