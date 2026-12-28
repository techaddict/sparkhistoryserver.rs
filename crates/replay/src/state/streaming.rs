//! Structured Streaming, after `StreamingQueryStatusListener` in Spark.
use super::kept::Kept;
use super::shared::Shared;
use crate::events::{QueryProgress, QueryStarted, QueryTerminated};
use anyhow::Result;
use prost::Message;
use shs_format::container::{BlockKind, Writer, pack, progress_id};
use shs_format::json::streaming_time;
use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};
use std::collections::BTreeMap;

/// Reports per message. The page shows the newest ones, so it needs few messages.
const REPORTS: usize = 200;
/// Fewer reports of this size are written when memory is short.
const REPORT_BYTES: usize = 256 << 10;

#[derive(Clone)]
pub struct Streaming {
    /// By run ID. Each has the reports that are not written yet.
    queries: BTreeMap<String, (StreamingQuery, Vec<String>)>,
    written: Shared,
    kept: Kept<String>,
    ended: i64,
    next_number: u32,
    limit: i32,
}

impl Streaming {
    pub fn new(limit: i32) -> Self {
        Self {
            queries: BTreeMap::new(),
            written: Shared::new(BlockKind::StreamingProgress),
            kept: Kept::default(),
            ended: 0,
            next_number: 0,
            limit,
        }
    }

    pub fn started(&mut self, e: QueryStarted) {
        let Some(start_time) = e.timestamp.as_deref().and_then(streaming_time) else { return };
        self.kept.save(&e.run_id, None);
        let (query, _) = self.queries.entry(e.run_id.clone()).or_insert_with(|| {
            let number = self.next_number;
            self.next_number += 1;
            (StreamingQuery { number, ..Default::default() }, Vec::new())
        });
        // A query can start again with the same run ID. It keeps its number and its reports.
        *query = StreamingQuery {
            run_id: e.run_id,
            id: e.id,
            name: e.name,
            start_time,
            active: true,
            exception: None,
            dropped: false,
            ..std::mem::take(query)
        };
    }

    pub fn progress(&mut self, e: QueryProgress, writer: &mut Writer) -> Result<()> {
        let Some((query, reports)) = self.queries.get_mut(&e.run_id) else { return Ok(()) };
        query.reports += 1;
        reports.push(e.report);
        if reports.len() == REPORTS {
            write(query, reports, &mut self.written, writer)
        } else {
            Ok(())
        }
    }

    pub fn terminated(&mut self, e: QueryTerminated, writer: &mut Writer) -> Result<()> {
        let Some((query, reports)) = self.queries.get_mut(&e.run_id) else { return Ok(()) };
        write(query, reports, &mut self.written, writer)?;
        if !self.kept.contains(&e.run_id) {
            return Ok(());
        }
        query.active = false;
        query.exception = e.exception;
        self.ended += 1;
        // Spark takes the time of the replay as the end, so those that ended first go first.
        self.kept.save(&e.run_id, Some(self.ended));
        let count = self.kept.droppable() as i64 - i64::from(self.limit);
        for dropped in self.kept.drop_oldest(count.max(0) as usize) {
            if let Some((query, _)) = self.queries.get_mut(&dropped) {
                query.dropped = true;
            }
        }
        Ok(())
    }

    /// Writes the reports that wait, but not a few small ones.
    pub fn write_reports(&mut self, writer: &mut Writer) -> Result<()> {
        for (query, reports) in self.queries.values_mut() {
            if reports.iter().map(String::len).sum::<usize>() >= REPORT_BYTES {
                write(query, reports, &mut self.written, writer)?;
            }
        }
        Ok(())
    }

    /// Forgets the queries that Spark dropped, and writes the reports that wait. Returns whether it
    /// forgot any.
    pub fn forget_dropped(&mut self, writer: &mut Writer) -> Result<bool> {
        self.write_reports(writer)?;
        let before = self.queries.len();
        for (query, _) in self.queries.values() {
            if query.dropped {
                for block in 0..query.report_blocks {
                    self.written.remove(progress_id(query.number, block), writer);
                }
                self.kept.forget(&query.run_id);
            }
        }
        self.queries.retain(|_, (query, _)| !query.dropped);
        Ok(self.queries.len() < before)
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        for (query, reports) in self.queries.values_mut() {
            write(query, reports, &mut self.written, writer)?;
        }
        self.written.write(writer)?;
        let queries = self.queries.into_values().map(|(query, _)| query).collect::<Vec<_>>();
        match queries.is_empty() {
            true => Ok(()),
            false => {
                writer.add(BlockKind::StreamingQueries, 0, 0, &pack(&StreamingQueries { queries })?)
            }
        }
    }
}

fn write(
    query: &mut StreamingQuery,
    reports: &mut Vec<String>,
    written: &mut Shared,
    writer: &mut Writer,
) -> Result<()> {
    if reports.is_empty() {
        return Ok(());
    }
    let progress = StreamingProgress { reports: std::mem::take(reports) };
    let id = progress_id(query.number, query.report_blocks);
    query.report_blocks += 1;
    written.add(id, progress.encode_to_vec(), writer)
}
