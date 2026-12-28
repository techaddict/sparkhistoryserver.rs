//! Streaming queries with the reports that Spark writes after each batch, as far as the pages show
//! them.
use anyhow::Result;
use serde::{Deserialize, Deserializer};
use shs_api::app::OpenApp;
use shs_format::container::{BlockKind, progress_id};
use shs_format::json::streaming_time;
use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Report {
    #[serde(deserialize_with = "or_default")]
    timestamp: String,
    /// From `timestamp`.
    #[serde(skip)]
    pub time: i64,
    pub batch_id: i64,
    #[serde(deserialize_with = "or_default")]
    sources: Vec<Source>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Source {
    #[serde(deserialize_with = "rate")]
    input_rows_per_second: f64,
    #[serde(deserialize_with = "rate")]
    processed_rows_per_second: f64,
}

impl Default for Source {
    fn default() -> Self {
        Self { input_rows_per_second: f64::NAN, processed_rows_per_second: f64::NAN }
    }
}

fn or_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    deserializer: D,
) -> Result<T, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// Rates that are not finite are texts in the log, such as `"NaN"`.
fn rate<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Rate {
        Number(f64),
        Text(String),
        Missing(()),
    }
    Ok(match Rate::deserialize(deserializer)? {
        Rate::Number(rate) => rate,
        Rate::Text(text) => text.parse().unwrap_or(f64::NAN),
        Rate::Missing(()) => 0.0,
    })
}

impl Report {
    /// `None` for a report that Spark can't show.
    fn parse(json: &str) -> Option<Self> {
        let mut report: Self = serde_json::from_str(json).ok()?;
        report.time = streaming_time(&report.timestamp)?;
        Some(report)
    }

    /// Of all sources together.
    pub fn input_rate(&self) -> f64 {
        self.sources.iter().map(|source| source.input_rows_per_second).sum::<f64>() + 0.0
    }

    pub fn process_rate(&self) -> f64 {
        self.sources.iter().map(|source| source.processed_rows_per_second).sum::<f64>() + 0.0
    }
}

/// A rate that charts and averages can use.
pub fn finite(rate: f64) -> f64 {
    if rate.is_finite() { rate } else { 0.0 }
}

/// The queries that Spark shows, by their start.
pub fn queries(app: &OpenApp) -> Result<Vec<StreamingQuery>> {
    let all: Option<StreamingQueries> = app.reader.message(BlockKind::StreamingQueries, 0, 0)?;
    let mut queries = all.unwrap_or_default().queries;
    queries.retain(|query| !query.dropped && query.start_time >= 0);
    queries.sort_by(|a, b| (a.start_time, &a.run_id).cmp(&(b.start_time, &b.run_id)));
    Ok(queries)
}

/// The newest reports of a query, by time.
pub fn reports(app: &OpenApp, query: &StreamingQuery, most: usize) -> Result<Vec<Report>> {
    let mut texts = Vec::new();
    for block in (0..query.report_blocks).rev() {
        if texts.len() >= most {
            break;
        }
        let id = progress_id(query.number, block);
        app.reader.shared(
            BlockKind::StreamingProgress,
            &[id],
            |_, progress: StreamingProgress| {
                texts.extend(progress.reports.into_iter().rev());
                Ok(())
            },
        )?;
    }
    texts.truncate(most);
    let mut reports: Vec<_> = texts.iter().rev().filter_map(|text| Report::parse(text)).collect();
    // Those with the same time come by the text of their batch, as in Spark's keys.
    let key = |report: &Report| (report.timestamp.clone(), report.batch_id.to_string());
    reports.sort_by_cached_key(key);
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_a_log_can_have() {
        let json = r#"{"timestamp":"2026-12-24T19:56:35.423Z","batchId":3,"name":null,
            "durationMs":{"triggerExecution":870,"getBatch":1},"eventTime":null,
            "sources":[{"numInputRows":2,"inputRowsPerSecond":1.5},
                       {"numInputRows":3,"inputRowsPerSecond":2,"processedRowsPerSecond":"NaN"}]}"#;
        let report = Report::parse(json).unwrap();
        assert_eq!((report.time, report.batch_id), (1_798_142_195_423, 3));
        assert_eq!(report.input_rate(), 3.5);
        assert!(report.process_rate().is_nan());
        assert!(Report::parse(r#"{"timestamp":"now"}"#).is_none());
        assert!(Report::parse("{}").is_none());
    }
}
