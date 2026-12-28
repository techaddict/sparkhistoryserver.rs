//! Cached RDDs, after `LiveRDD` in Spark.
use super::executors::{Executor, add_delta};
use super::lazy::Lazy;
use crate::events::{BlockInfo, RddInfo, StorageLevel};
use crate::scala_order::{Table, hash_str};
use prost::Message;
use shs_format::proto::{RddDataDistribution, RddPartitionInfo, RddStorageInfo};
use std::collections::{BTreeMap, HashMap};

#[derive(Clone)]
pub struct Rdd {
    name: String,
    level: StorageLevel,
    num_partitions: i32,
    memory: i64,
    disk: i64,
    /// Block name to position in `partitions`.
    positions: HashMap<String, u64>,
    partitions: BTreeMap<u64, RddPartitionInfo>,
    next_position: u64,
    /// By executor.
    shares: BTreeMap<String, Share>,
    table: Table,
}

/// One executor's part of the RDD.
#[derive(Default, Clone)]
struct Share {
    memory: i64,
    disk: i64,
    on_heap: i64,
    off_heap: i64,
    added: u64,
}

impl Rdd {
    pub fn new(info: &RddInfo) -> Self {
        Self {
            name: info.name.clone(),
            level: info.level,
            num_partitions: info.partitions,
            memory: 0,
            disk: 0,
            positions: HashMap::new(),
            partitions: BTreeMap::new(),
            next_position: 0,
            shares: BTreeMap::new(),
            table: Table::default(),
        }
    }

    pub fn has_block(&self, block: &str, executor: &str) -> bool {
        let position = self.positions.get(block);
        position.is_some_and(|p| self.partitions[p].executors.iter().any(|e| e == executor))
    }

    /// Changes one block. Returns how many blocks the executor gained: 1, 0 or -1.
    pub fn update_block(&mut self, info: &BlockInfo, memory: i64, disk: i64) -> i32 {
        let id = &info.manager.executor;
        let position = *self.positions.entry(info.block.clone()).or_insert_with(|| {
            self.next_position += 1;
            self.next_position
        });
        let old = self.partitions.remove(&position).unwrap_or_default();
        let mut executors = old.executors;
        let gained = if !info.level.is_valid() {
            executors.retain(|e| e != id);
            -1
        } else if executors.contains(id) {
            0
        } else {
            executors.push(id.clone());
            1
        };
        if executors.is_empty() {
            self.positions.remove(&info.block);
        } else {
            let memory = add_delta(old.memory_used, memory);
            let disk = add_delta(old.disk_used, disk);
            let partition = self.partition(info.block.clone(), executors, memory, disk);
            self.partitions.insert(position, partition);
        }
        self.memory = add_delta(self.memory, memory);
        self.disk = add_delta(self.disk, disk);
        gained
    }

    fn partition(
        &self,
        block_name: String,
        executors: Vec<String>,
        memory_used: i64,
        disk_used: i64,
    ) -> RddPartitionInfo {
        let level = StorageLevel {
            disk: disk_used > 0,
            memory: memory_used > 0,
            off_heap: self.level.off_heap,
            deserialized: memory_used > 0 && self.level.deserialized,
            replication: executors.len() as i32,
        };
        let storage_level = level.description();
        RddPartitionInfo { block_name, storage_level, memory_used, disk_used, executors }
    }

    /// Changes the executor's share of the RDD.
    pub fn update_share(
        &mut self,
        executor: &Executor,
        level: &StorageLevel,
        memory: i64,
        disk: i64,
    ) {
        if !self.shares.contains_key(&executor.info.id) {
            self.table.grow(self.shares.len());
            self.next_position += 1;
            let share = Share { added: self.next_position, ..Default::default() };
            self.shares.insert(executor.info.id.clone(), share);
        }
        let share = self.shares.get_mut(&executor.info.id).expect("just added");
        share.memory = add_delta(share.memory, memory);
        share.disk = add_delta(share.disk, disk);
        if executor.info.memory_metrics.is_some() {
            let used = if level.off_heap { &mut share.off_heap } else { &mut share.on_heap };
            *used = add_delta(*used, memory);
        }
    }

    pub fn remove_share(&mut self, executor: &str) {
        self.shares.remove(executor);
    }

    /// Takes the executor off every partition. `keep_sizes` leaves the sizes of the partitions
    /// that other executors also have.
    pub fn remove_executor(&mut self, executor: &str, keep_sizes: bool) {
        let has_it = |p: &RddPartitionInfo| p.executors.iter().any(|e| e == executor);
        let positions: Vec<_> = self
            .partitions
            .iter()
            .filter(|(_, p)| has_it(p))
            .map(|(position, _)| *position)
            .collect();
        for position in positions {
            let Some(mut old) = self.partitions.remove(&position) else { continue };
            let copies = old.executors.len() as i64;
            old.executors.retain(|e| e != executor);
            if copies == 1 {
                self.positions.remove(&old.block_name);
                self.memory = add_delta(self.memory, -old.memory_used);
                self.disk = add_delta(self.disk, -old.disk_used);
                continue;
            }
            let (memory, disk) = match keep_sizes {
                true => (0, 0),
                false => (old.memory_used / copies, old.disk_used / copies),
            };
            self.memory = add_delta(self.memory, -memory);
            self.disk = add_delta(self.disk, -disk);
            let (memory, disk) =
                (add_delta(old.memory_used, -memory), add_delta(old.disk_used, -disk));
            let partition = self.partition(old.block_name, old.executors, memory, disk);
            self.partitions.insert(position, partition);
        }
    }

    /// Gives the executors back what the RDD used, for when it is dropped.
    pub fn release(self, executors: &mut BTreeMap<String, Lazy<Executor>>) {
        for id in self.partitions.values().flat_map(|partition| &partition.executors) {
            if let Some(executor) = executors.get_mut(id) {
                executor.info.rdd_blocks -= 1;
            }
        }
        for (id, share) in self.shares {
            let Some(executor) = executors.get_mut(&id) else { continue };
            if let Some(metrics) = &mut executor.info.memory_metrics {
                let (used, released) = match self.level.off_heap {
                    true => (&mut metrics.used_off_heap_storage_memory, share.off_heap),
                    false => (&mut metrics.used_on_heap_storage_memory, share.on_heap),
                };
                *used = add_delta(*used, -released);
            }
            executor.info.memory_used = add_delta(executor.info.memory_used, -share.memory);
            executor.info.disk_used = add_delta(executor.info.disk_used, -share.disk);
        }
    }

    /// All but the partitions.
    pub fn info(&self, id: i32, executors: &BTreeMap<String, Lazy<Executor>>) -> RddStorageInfo {
        let mut shares: Vec<_> = self.shares.iter().collect();
        shares.sort_by_key(|(id, share)| (self.table.key(hash_str(id)), share.added));
        let distribution = |(id, share): (&String, &Share)| {
            let shown = executors.get(id)?.share.clone();
            Some(RddDataDistribution {
                memory_used: share.memory,
                disk_used: share.disk,
                on_heap_memory_used: shown.on_heap_memory_remaining.map(|_| share.on_heap),
                off_heap_memory_used: shown.off_heap_memory_remaining.map(|_| share.off_heap),
                ..shown
            })
        };
        RddStorageInfo {
            id,
            name: self.name.clone(),
            num_partitions: self.num_partitions,
            num_cached_partitions: self.partitions.len() as i32,
            storage_level: self.level.description(),
            memory_used: self.memory,
            disk_used: self.disk,
            data_distribution: shares.into_iter().filter_map(distribution).collect(),
            partitions: Vec::new(),
        }
    }

    /// Adds the partitions to an encoded `info`. One at a time, as there can be very many.
    pub fn encode_partitions(&self, info: &mut Vec<u8>) {
        for partition in self.partitions.values() {
            let one = RddStorageInfo { partitions: vec![partition.clone()], ..Default::default() };
            one.encode(info).expect("a vector grows");
        }
    }
}
