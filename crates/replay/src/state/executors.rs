//! Executors, after `LiveExecutor` in Spark.
use crate::events::{BlockManagerAdded, ExecutorAdded, StorageLevel, TaskEnd};
use crate::metrics::Peaks;
use shs_format::columns::metric as m;
use shs_format::proto::{
    ExecutorSummary, MemoryMetrics, RddDataDistribution, ResourceEntry, ResourceInformation,
};
use std::collections::BTreeSet;

pub const DRIVER: &str = "driver";

pub fn add_delta(old: i64, delta: i64) -> i64 {
    (old + delta).max(0)
}

#[derive(Clone)]
pub struct Executor {
    pub info: ExecutorSummary,
    pub host: Option<String>,
    pub peaks: Peaks,
    pub excluded_in: BTreeSet<i32>,
    /// What its share of each RDD shows of the executor itself. Spark changes this only when one of
    /// its RDD blocks changes, but then for all of them.
    pub share: RddDataDistribution,
}

impl Executor {
    pub fn new(id: &str, time: i64) -> Self {
        Self {
            info: ExecutorSummary {
                id: id.to_owned(),
                is_active: true,
                add_time: time,
                ..Default::default()
            },
            host: None,
            peaks: Peaks::default(),
            excluded_in: BTreeSet::new(),
            share: RddDataDistribution::default(),
        }
    }

    pub fn summary(&self) -> ExecutorSummary {
        ExecutorSummary {
            host_port: self.address(),
            peak_memory_metrics: self.peaks.message(),
            excluded_in_stages: self.excluded_in.iter().copied().collect(),
            ..self.info.clone()
        }
    }

    pub fn address(&self) -> Option<String> {
        self.info.host_port.clone().or_else(|| self.host.clone())
    }

    /// The host, without the port when only the address is known.
    pub fn host_name(&self) -> &str {
        match (&self.host, &self.info.host_port) {
            (Some(host), _) => host,
            (None, Some(address)) => address.rsplit_once(':').map_or(address, |(host, _)| host),
            (None, None) => "",
        }
    }

    pub fn added(&mut self, event: ExecutorAdded, max_tasks: i32) {
        let info = event.info;
        self.host = Some(info.host);
        self.info.is_active = true;
        self.info.total_cores = info.cores;
        self.info.max_tasks = max_tasks;
        self.info.executor_logs = info.logs.in_protocol_order();
        self.info.attributes = info.attributes.unwrap_or_default().in_protocol_order();
        self.info.resources = (info.resources.unwrap_or_default().0.into_iter())
            .map(|(key, r)| {
                let value = ResourceInformation { name: r.name, addresses: r.addresses };
                ResourceEntry { key, value: Some(value) }
            })
            .collect();
        self.info.resource_profile_id = info.profile.unwrap_or(0);
    }

    pub fn block_manager_added(&mut self, event: &BlockManagerAdded) {
        let manager = &event.manager;
        self.info.host_port = Some(format!("{}:{}", manager.host, manager.port));
        if let Some(on_heap) = event.on_heap {
            // A driver without cores runs no tasks, so it has no off-heap memory to show.
            let runs_tasks = manager.executor != DRIVER || self.info.total_cores > 0;
            // Below 0 means unknown.
            self.info.memory_metrics = (on_heap >= 0).then(|| MemoryMetrics {
                total_on_heap_storage_memory: on_heap,
                total_off_heap_storage_memory: event.off_heap.filter(|_| runs_tasks).unwrap_or(0),
                ..Default::default()
            });
        }
        self.info.is_active = true;
        self.info.max_memory = event.memory;
    }

    pub fn use_storage(&mut self, level: &StorageLevel, memory: i64, disk: i64) {
        if let Some(metrics) = &mut self.info.memory_metrics {
            let used = match level.off_heap {
                true => &mut metrics.used_off_heap_storage_memory,
                false => &mut metrics.used_on_heap_storage_memory,
            };
            *used = add_delta(*used, memory);
        }
        self.info.memory_used = add_delta(self.info.memory_used, memory);
        self.info.disk_used = add_delta(self.info.disk_used, disk);
    }

    pub fn refresh_share(&mut self) {
        let info = &self.info;
        let heap = info.memory_metrics.as_ref();
        self.share = RddDataDistribution {
            address: self.address(),
            memory_remaining: info.max_memory - info.memory_used,
            on_heap_memory_remaining: heap
                .map(|h| h.total_on_heap_storage_memory - h.used_on_heap_storage_memory),
            off_heap_memory_remaining: heap
                .map(|h| h.total_off_heap_storage_memory - h.used_off_heap_storage_memory),
            ..Default::default()
        };
    }

    pub fn task_started(&mut self) {
        self.info.active_tasks += 1;
        self.info.total_tasks += 1;
    }

    pub fn task_ended(&mut self, event: &TaskEnd) {
        let counts = event.reason.counts();
        self.info.active_tasks -= counts.active;
        self.info.completed_tasks += counts.completed;
        self.info.failed_tasks += counts.failed;
        self.peaks.raise(&event.peaks);
        // A resubmitted task was already counted when it ended the first time.
        if !event.reason.is_resubmitted() {
            let metrics = &event.metrics.0;
            self.info.total_duration += event.info.finish - event.info.launch;
            self.info.total_gc_time += metrics[m::GC_TIME];
            self.info.total_input_bytes += metrics[m::INPUT_BYTES];
            self.info.total_shuffle_read += metrics[m::LOCAL_BYTES] + metrics[m::REMOTE_BYTES];
            self.info.total_shuffle_write += metrics[m::WRITE_BYTES];
        }
    }
}

/// How many tasks fit on `cores`. Spark counts in billionths of a core, so 1 / 0.1 is 10, not 9.
pub fn task_slots(cores: i32, cpus_per_task: f64) -> i32 {
    let per_task = billionths(cpus_per_task).unwrap_or(BILLION);
    i32::try_from(i64::from(cores) * BILLION / per_task).unwrap_or(i32::MAX)
}

const BILLION: i64 = 1_000_000_000;

fn billionths(cpus: f64) -> Option<i64> {
    let valid = (1e-9..=f64::from(i32::MAX)).contains(&cpus);
    valid.then(|| (cpus * BILLION as f64).round() as i64)
}

/// Spark ignores other values, in a resource profile as in `spark.task.cpus`.
pub fn is_usable(cpus: f64) -> bool {
    billionths(cpus).is_some()
}

pub fn parse_cpus(text: &str) -> Option<f64> {
    text.parse().ok().filter(|cpus| is_usable(*cpus))
}
