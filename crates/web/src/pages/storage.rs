//! Cached RDDs and the blocks of receivers, after Spark's `StoragePage` and `RDDPage`.
use crate::app::AppPage;
use crate::layout::{Header, Needs, app_page, fact, folding, listing_table};
use crate::request::{Problem, Result};
use crate::table::{Column, Table, UNKNOWN, page_number, required_number};
use crate::text::{java_order, text};
use maud::{Markup, PreEscaped, html};
use shs_format::proto::{RddDataDistribution, RddStorageInfo, StreamBlock};
use shs_format::text::{bytes, fixed};
use std::collections::{BTreeMap, HashMap};

pub fn show(page: &AppPage) -> Result<Markup> {
    let mut stored = page.app.rdds()?;
    stored.rdds.retain(|rdd| rdd.num_cached_partitions > 0);
    let content = html! {
        @if !stored.rdds.is_empty() { (rdd_table(page, &stored.rdds)) }
        @if !stored.stream_blocks.is_empty() { (receiver_blocks(&stored.stream_blocks)) }
    };
    Ok(app_page(page, "Storage", Needs::default(), content))
}

fn rdd_table(page: &AppPage, rdds: &[RddStorageInfo]) -> Markup {
    let header = |name, tooltip| Header { name, tooltip: Some(tooltip) };
    let headers = [
        Header { name: "ID", tooltip: None },
        header("RDD Name", "Name of the persisted RDD"),
        header(
            "Storage Level",
            "StorageLevel displays where the persisted RDD is stored, format of the persisted RDD \
             (serialized or de-serialized) and replication factor of the persisted RDD",
        ),
        header("Cached Partitions", "Number of partitions cached"),
        header("Fraction Cached", "Fraction of total partitions cached"),
        header("Size in Memory", "Total size of partitions in memory"),
        header("Size on Disk", "Total size of partitions on the disk"),
    ];
    let rows = html! { @for rdd in rdds {
        tr {
            td { (rdd.id) }
            td {
                a href=(page.link(&format!("/storage/rdd/?id={}", rdd.id))) { (text(&rdd.name)) }
            }
            td { (text(&rdd.storage_level)) }
            td { (rdd.num_cached_partitions) }
            td { (percent(rdd.num_cached_partitions, rdd.num_partitions)) }
            (size_cell(rdd.memory_used))
            (size_cell(rdd.disk_used))
        }
    } };
    let table = listing_table("storage-by-rdd-table", true, &headers, rows);
    let title = html! { "RDDs (" (rdds.len()) ")" };
    html! { div { (folding(None, "aggregated-rdds", "collapse-aggregated-rdds", title, table)) } }
}

fn percent(part: i32, all: i32) -> String {
    match f64::from(part) * 100.0 / f64::from(all) {
        share if share.is_finite() => format!("{}%", fixed(share, 2)),
        share if share.is_nan() => "NaN%".into(),
        _ => "Infinity%".into(),
    }
}

/// The browser sorts by the number.
fn size_cell(size: i64) -> Markup {
    html! { td sorttable_customkey=(size) { (bytes(size)) } }
}

fn plain(names: &[&'static str]) -> Vec<Header<'static>> {
    names.iter().map(|name| Header { name, tooltip: None }).collect()
}

fn receiver_blocks(blocks: &[StreamBlock]) -> Markup {
    let mut by_executor: BTreeMap<Vec<u16>, Vec<&StreamBlock>> = BTreeMap::new();
    let mut by_name: BTreeMap<Vec<u16>, Vec<&StreamBlock>> = BTreeMap::new();
    for block in blocks {
        by_executor.entry(block.executor_id.encode_utf16().collect()).or_default().push(block);
        by_name.entry(block.name.encode_utf16().collect()).or_default().push(block);
    }
    let sum = |blocks: &[&StreamBlock], size: fn(&StreamBlock) -> i64| {
        blocks.iter().map(|block| size(block)).fold(0, i64::wrapping_add)
    };
    let executors = html! { @for blocks in by_executor.values() {
        tr {
            td { (text(&blocks[0].executor_id)) }
            td { (text(&blocks[0].host_port)) }
            (size_cell(sum(blocks, |block| block.memory_size)))
            (size_cell(sum(blocks, |block| block.disk_size)))
            td { (blocks.len()) }
        }
    } };
    let copies = html! { @for blocks in by_name.values() {
        @for (at, block) in blocks.iter().enumerate() {
            @let (level, size) = level_and_size(block);
            tr {
                @if at == 0 {
                    td rowspan=(blocks.len()) { (text(&block.name)) }
                    td rowspan=(blocks.len()) { (blocks.len()) }
                }
                td { (text(&block.host_port)) }
                td { (level) }
                td { (bytes(size)) }
            }
        }
    } };
    let executor_headers = plain(&[
        "Executor ID",
        "Address",
        "Total Size in Memory",
        "Total Size on Disk",
        "Stream Blocks",
    ]);
    let block_headers =
        plain(&["Block ID", "Replication Level", "Location", "Storage Level", "Size"]);
    html! {
        div {
            h4 { "Receiver Blocks" }
            div {
                h5 { "Aggregated Block Metrics by Executor" }
                (listing_table(
                    "storage-by-executor-stream-blocks", true, &executor_headers, executors,
                ))
            }
            div {
                h5 { "Blocks" }
                (listing_table("storage-by-block-table", false, &block_headers, copies))
            }
        }
    }
}

fn level_and_size(block: &StreamBlock) -> (&'static str, i64) {
    match (block.use_disk, block.deserialized) {
        (true, _) => ("Disk", block.disk_size),
        (false, true) => ("Memory", block.memory_size),
        (false, false) => ("Memory Serialized", block.memory_size),
    }
}

struct Block {
    name: String,
    level: String,
    memory: i64,
    disk: i64,
    executors: String,
}

pub fn rdd(page: &AppPage) -> Result<Markup> {
    page.request.required("id")?;
    let number = page_number(page.request, "block")?;
    let id = required_number(page.request, "id")?;
    let Some(rdd) = page.app.rdd(id)? else {
        return Ok(app_page(page, "RDD Not Found", Needs::default(), html! {}));
    };
    let headers = plain(&["Host", "On Heap Memory Usage", "Off Heap Memory Usage", "Disk Usage"]);
    let hosts = html! { @for host in &rdd.data_distribution { (host_row(host)) } };
    let blocks = match block_table(page, number, &rdd) {
        Err(Problem::BadRequest(message) | Problem::BadNumber(message)) => {
            html! { ."alert alert-danger" { (text(&message)) } }
        }
        other => other?,
    };
    let scroll = "$(function() {
  if (/.*&block.sort=.*$/.test(location.search)) {
    var topOffset = $(\"#blocks-section\").offset().top;
    $(\"html,body\").animate({scrollTop: topOffset}, 200);
  }
});";
    let content = html! {
        .row { .col-12 { ul.list-unstyled {
            (fact("Storage Level:", text(&rdd.storage_level)))
            (fact("Cached Partitions:", html! { (rdd.num_cached_partitions) }))
            (fact("Total Partitions:", html! { (rdd.num_partitions) }))
            (fact("Memory Size:", html! { (bytes(rdd.memory_used)) }))
            (fact("Disk Size:", html! { (bytes(rdd.disk_used)) }))
        } } }
        .row { .col-12 {
            h4 { "Data Distribution on " (rdd.data_distribution.len()) " Executors" }
            (listing_table("rdd-storage-by-worker-table", true, &headers, hosts))
        } }
        div {
            h4 #blocks-section { (rdd.partitions.len()) " Partitions" }
            (blocks)
            script nonce=(page.request.nonce) { (PreEscaped(scroll)) }
        }
    };
    Ok(app_page(page, &format!("RDD Storage Info for {}", rdd.name), Needs::default(), content))
}

fn host_row(host: &RddDataDistribution) -> Markup {
    let usage = |used: Option<i64>, left: Option<i64>| {
        html! { td {
            (bytes(used.unwrap_or(0))) " (" (bytes(left.unwrap_or(0))) " Remaining)"
        } }
    };
    html! {
        tr {
            td { (text(host.address.as_deref().unwrap_or(""))) }
            (usage(host.on_heap_memory_used, host.on_heap_memory_remaining))
            (usage(host.off_heap_memory_used, host.off_heap_memory_remaining))
            td { (bytes(host.disk_used)) }
        }
    }
}

fn block_table(page: &AppPage, number: i32, rdd: &RddStorageInfo) -> Result<Markup> {
    let executors = page.app.executors()?.executors;
    let hosts: HashMap<&str, &str> = executors
        .iter()
        .filter(|executor| executor.is_active)
        .map(|one| (one.id.as_str(), one.host_port.as_deref().unwrap_or("")))
        .collect();
    let block = |partition: &shs_format::proto::RddPartitionInfo| {
        let ids = partition.executors.iter().map(String::as_str);
        let mut hosts: Vec<&str> = ids.map(|id| hosts.get(id).copied().unwrap_or(id)).collect();
        hosts.sort_by(|a, b| java_order(a, b));
        Block {
            name: partition.block_name.clone(),
            level: partition.storage_level.clone(),
            memory: partition.memory_used,
            disk: partition.disk_used,
            executors: hosts.join(" "),
        }
    };
    let table = Table::<Block> {
        tag: "block",
        id: "rdd-storage-by-block-table",
        class: "table table-bordered table-sm table-striped table-head-clickable",
        columns: vec![
            Column::new("Block Name", "", Some(|a, b| java_order(&a.name, &b.name))),
            Column::new("Storage Level", "", Some(|a, b| java_order(&a.level, &b.level))),
            Column::new("Size in Memory", "", Some(|a, b| a.memory.cmp(&b.memory))),
            Column::new("Size on Disk", "", Some(|a, b| a.disk.cmp(&b.disk))),
            Column::new("Executors", "", Some(|a, b| java_order(&a.executors, &b.executors))),
        ],
        default_sort: "Block Name",
        complaints: UNKNOWN,
        path: page.link(&format!("/storage/rdd/?id={}", rdd.id)),
        anchor: "",
        header_anchor: "block",
    };
    let rows = rdd.partitions.iter().map(block).collect();
    table.show(page.request, number, rows, |block| {
        html! {
            tr {
                td { (text(&block.name)) }
                td { (text(&block.level)) }
                td { (bytes(block.memory)) }
                td { (bytes(block.disk)) }
                td { (text(&block.executors)) }
            }
        }
    })
}
