//! The history file format: checksummed blocks plus an index that locates them.
pub mod container;
pub mod tasks;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/shs.v1.rs"));
}
