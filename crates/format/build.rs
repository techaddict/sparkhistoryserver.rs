use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{FieldDescriptorProto, FileDescriptorProto};

/// Fields shown as a date. Every other time is a duration.
const DATES: [&str; 5] = [
    "App.start_time",
    "App.end_time",
    "App.last_updated",
    "ExecutorSummary.add_time",
    "ProcessSummary.add_time",
];
const OPTIONAL_DATES: [&str; 6] = [
    "JobData.submission_time",
    "JobData.completion_time",
    "StageData.submission_time",
    "StageData.first_task_launched_time",
    "StageData.completion_time",
    "ExecutorSummary.remove_time",
];
/// Fields the pages need but the REST API does not have.
const NOT_IN_API: [&str; 7] = [
    "JobData.skipped_stages",
    "JobData.sql_execution_id",
    "StageData.job_ids",
    "StageData.locality",
    "JobData.dropped",
    "StageData.dropped",
    "ExecutorSummary.dropped",
];

const TEXT_ENTRIES: [&str; 3] =
    ["ExecutorSummary.executor_logs", "ExecutorSummary.attributes", "ProcessSummary.process_logs"];

/// Generates the messages, with the serde attributes that turn them into Spark's REST API JSON.
fn main() {
    println!("cargo:rerun-if-changed=proto/history.proto");
    let files =
        protox::compile(["proto/history.proto"], ["proto"]).expect("history.proto is valid");
    let mut config = prost_build::Config::new();
    config.btree_map(["."]);
    config.type_attribute(".", "#[derive(serde::Serialize)] #[serde(rename_all = \"camelCase\")]");
    for message in files.file.iter().flat_map(|file| &file.message_type) {
        for field in &message.field {
            let single = field.label() != Label::Repeated;
            if field.proto3_optional() || (single && field.r#type() == Type::Message) {
                let path = format!("{}.{}", message.name(), field.name());
                config.field_attribute(path, "#[serde(skip_serializing_if = \"Option::is_none\")]");
            }
        }
    }
    for path in DATES {
        config.field_attribute(path, "#[serde(serialize_with = \"crate::json::date\")]");
    }
    for path in OPTIONAL_DATES {
        config.field_attribute(path, "#[serde(serialize_with = \"crate::json::optional_date\")]");
    }
    for path in TEXT_ENTRIES {
        config.field_attribute(path, "#[serde(serialize_with = \"crate::json::text_map\")]");
    }
    config.field_attribute(
        "ExecutorSummary.resources",
        "#[serde(serialize_with = \"crate::json::resource_map\")]",
    );
    for path in NOT_IN_API {
        config.field_attribute(path, "#[serde(skip)]");
    }
    config.field_attribute(
        "RddStorageInfo.data_distribution",
        "#[serde(skip_serializing_if = \"Vec::is_empty\")]",
    );
    config.field_attribute("PeakMetrics.values", "#[serde(flatten, with = \"crate::peaks\")]");
    config.field_attribute("ExecutorSummary.total_gc_time", "#[serde(rename = \"totalGCTime\")]");
    let sizes = sizes(&files.file[0]);
    config.compile_fds(files).expect("generate Rust types");
    let out = std::env::var("OUT_DIR").expect("Cargo sets it");
    std::fs::write(format!("{out}/sizes.rs"), sizes).expect("write the sizes");
}

/// A table of what the entries of each message take in memory, for `src/sizes.rs`.
fn sizes(file: &FileDescriptorProto) -> String {
    let mut messages = Vec::new();
    for message in &file.message_type {
        messages.push((message.name().to_owned(), message));
        let entries = message.nested_type.iter();
        messages
            .extend(entries.map(|entry| (format!("{}.{}", message.name(), entry.name()), entry)));
    }
    let position = |field: &FieldDescriptorProto| {
        let name = field.type_name().strip_prefix(".shs.v1.")?;
        messages.iter().position(|(known, _)| known == name)
    };
    let rust = |field: &FieldDescriptorProto| match field.r#type() {
        Type::Message => field.type_name().rsplit('.').next().unwrap_or_default().to_owned(),
        Type::String | Type::Bytes => "String".to_owned(),
        Type::Bool => "bool".to_owned(),
        Type::Int32 | Type::Sint32 | Type::Uint32 | Type::Fixed32 => "u32".to_owned(),
        Type::Int64 | Type::Sint64 | Type::Uint64 | Type::Double => "u64".to_owned(),
        other => panic!("the size of {other:?} is not known"),
    };
    let (mut table, mut known) = (String::new(), String::new());
    for (at, (name, message)) in messages.iter().enumerate() {
        if !name.contains('.') {
            known += &format!("impl Known for {name} {{ const AT: usize = {at}; }}\n");
        }
        table += "&[";
        for field in &message.field {
            let nested = position(field);
            let map = nested
                .map(|at| messages[at].1)
                .filter(|entry| entry.options.as_ref().is_some_and(|options| options.map_entry()));
            let (what, packs) = match map {
                Some(entry) => {
                    (format!("({}, {})", rust(&entry.field[0]), rust(&entry.field[1])), false)
                }
                None => (rust(field), ["bool", "u32", "u64"].contains(&&*rust(field))),
            };
            let (repeated, map) = (field.label() == Label::Repeated, map.is_some());
            let other = matches!(field.r#type(), Type::Fixed32 | Type::Double);
            assert!(!(repeated && other), "src/sizes.rs only counts numbers of varying length");
            table += &format!(
                "Field {{ number: {}, size: size_of::<{what}>(), repeated: {repeated}, map: {map}, \
                 packs: {packs}, nested: {nested:?} }}, ",
                field.number()
            );
        }
        table += "],\n";
    }
    format!("{known}static MESSAGES: &[&[Field]] = &[\n{table}];\n")
}
