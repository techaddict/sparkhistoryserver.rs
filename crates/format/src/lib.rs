//! The history file format: checksummed blocks plus an index that locates them.
pub mod columns;
pub mod container;
pub mod json;
pub mod peaks;
pub mod place;
pub mod sizes;
pub mod tasks;
pub mod text;

#[allow(clippy::large_enum_variant)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/shs.v1.rs"));
}
