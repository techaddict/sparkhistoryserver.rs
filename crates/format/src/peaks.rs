//! Peak executor metrics: one value per name, in this order. The order is part of the file format.
use serde::Serializer;
use serde::ser::SerializeMap;

pub const COUNT: usize = 23;
pub const NAMES: [&str; COUNT] = [
    "JVMHeapMemory",
    "JVMOffHeapMemory",
    "OnHeapExecutionMemory",
    "OffHeapExecutionMemory",
    "OnHeapStorageMemory",
    "OffHeapStorageMemory",
    "OnHeapUnifiedMemory",
    "OffHeapUnifiedMemory",
    "DirectPoolMemory",
    "MappedPoolMemory",
    "ProcessTreeJVMVMemory",
    "ProcessTreeJVMRSSMemory",
    "ProcessTreePythonVMemory",
    "ProcessTreePythonRSSMemory",
    "ProcessTreeOtherVMemory",
    "ProcessTreeOtherRSSMemory",
    "MinorGCCount",
    "MinorGCTime",
    "MajorGCCount",
    "MajorGCTime",
    TOTAL_GC_TIME,
    "ConcurrentGCCount",
    "ConcurrentGCTime",
];
pub const TOTAL_GC_TIME: &str = "TotalGCTime";

pub fn position(name: &str) -> Option<usize> {
    NAMES.iter().position(|known| *known == name)
}

pub fn serialize<S: Serializer>(values: &[i64], serializer: S) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(COUNT))?;
    for (name, value) in NAMES.iter().zip(values) {
        map.serialize_entry(name, value)?;
    }
    map.end()
}
