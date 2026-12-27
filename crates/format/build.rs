use prost_types::field_descriptor_proto::{Label, Type};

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
    config.compile_fds(files).expect("generate Rust types");
}
