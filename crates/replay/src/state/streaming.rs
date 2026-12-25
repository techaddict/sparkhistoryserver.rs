//! Structured Streaming, after `StreamingQueryStatusListener` in Spark.
use super::kept::Kept;
use crate::events::{QueryProgress, QueryStarted, QueryTerminated};
use anyhow::Result;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::json::days;
use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};
use std::collections::BTreeMap;

/// Reports per block. The page shows the newest ones, so it needs few blocks.
const BLOCK: usize = 200;

#[derive(Default)]
pub struct Streaming {
    /// By run ID. Each has the reports that are not written yet.
    queries: BTreeMap<String, (StreamingQuery, Vec<String>)>,
    kept: Kept<String>,
    ended: i64,
    limit: usize,
}

impl Streaming {
    pub fn new(limit: usize) -> Self {
        Self { limit, ..Default::default() }
    }

    pub fn started(&mut self, e: QueryStarted) {
        let Some(start_time) = e.timestamp.as_deref().and_then(time) else { return };
        let query = StreamingQuery {
            run_id: e.run_id.clone(),
            id: e.id,
            name: e.name,
            start_time,
            active: true,
            number: self.queries.len() as u32,
            ..Default::default()
        };
        self.kept.save(&e.run_id, None);
        self.queries.entry(e.run_id).or_insert((query, Vec::new()));
    }

    pub fn progress(&mut self, e: QueryProgress, writer: &mut Writer) -> Result<()> {
        let Some((query, reports)) = self.queries.get_mut(&e.run_id) else { return Ok(()) };
        query.reports += 1;
        reports.push(e.report);
        if reports.len() == BLOCK { write(query, reports, writer) } else { Ok(()) }
    }

    pub fn terminated(&mut self, e: QueryTerminated) {
        let Some((query, _)) = self.queries.get_mut(&e.run_id) else { return };
        if !self.kept.contains(&e.run_id) {
            return;
        }
        query.active = false;
        query.exception = e.exception;
        self.ended += 1;
        // Spark takes the time of the replay as the end, so those that ended first go first.
        self.kept.save(&e.run_id, Some(self.ended));
        let ended = self.queries.values().filter(|(query, _)| !query.active && !query.dropped);
        for dropped in self.kept.drop_oldest(ended.count().saturating_sub(self.limit)) {
            if let Some((query, _)) = self.queries.get_mut(&dropped) {
                query.dropped = true;
            }
        }
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        for (query, reports) in self.queries.values_mut() {
            write(query, reports, writer)?;
        }
        let queries = self.queries.into_values().map(|(query, _)| query).collect::<Vec<_>>();
        match queries.is_empty() {
            true => Ok(()),
            false => {
                writer.add(BlockKind::StreamingQueries, 0, 0, &pack(&StreamingQueries { queries })?)
            }
        }
    }
}

fn write(query: &mut StreamingQuery, reports: &mut Vec<String>, writer: &mut Writer) -> Result<()> {
    if reports.is_empty() {
        return Ok(());
    }
    let progress = StreamingProgress { reports: std::mem::take(reports) };
    let (number, block) = (query.number.into(), query.report_blocks.into());
    query.report_blocks += 1;
    writer.add(BlockKind::StreamingProgress, number, block, &pack(&progress)?)
}

/// Reads `2026-12-24T19:56:34.683Z`, the only form that Spark reads here.
fn time(text: &str) -> Option<i64> {
    let number = |from: usize, len: usize| text.get(from..from + len)?.parse::<i64>().ok();
    let day = days(number(0, 4)?, number(5, 2)?)? + number(8, 2)? - 1;
    let seconds = ((day * 24 + number(11, 2)?) * 60 + number(14, 2)?) * 60 + number(17, 2)?;
    Some(seconds * 1000 + number(20, 3)?)
}
