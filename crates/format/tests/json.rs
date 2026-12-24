use shs_format::proto::{ExecutorStageSummary, JobData, PeakMetrics};

#[test]
fn messages_become_sparks_json() {
    let job = JobData { job_id: 3, submission_time: Some(1_430_917_381_651), ..Default::default() };
    let json = serde_json::to_value(&job).unwrap();
    assert_eq!(json["jobId"], 3);
    assert_eq!(json["submissionTime"], "2015-05-06T13:03:01.651GMT");
    assert_eq!(json["stageIds"], serde_json::json!([]));
    assert!(json.get("completionTime").is_none(), "Spark leaves out what is not set");
    assert!(json.get("skippedStages").is_none(), "not in Spark's API");
}

#[test]
fn peaks_are_listed_by_name() {
    let mut values = vec![0; shs_format::peaks::COUNT];
    values[0] = 7;
    let peaks = Some(PeakMetrics { values });
    let summary = ExecutorStageSummary { peak_memory_metrics: peaks, ..Default::default() };
    let json = serde_json::to_value(&summary).unwrap();
    let peaks = json["peakMemoryMetrics"].as_object().unwrap();
    assert_eq!(peaks["JVMHeapMemory"], 7);
    let mut names: Vec<_> = peaks.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(names, NAMES);
}

/// Sorted, from Spark's `ExecutorMetricType`.
const NAMES: [&str; 23] = [
    "ConcurrentGCCount",
    "ConcurrentGCTime",
    "DirectPoolMemory",
    "JVMHeapMemory",
    "JVMOffHeapMemory",
    "MajorGCCount",
    "MajorGCTime",
    "MappedPoolMemory",
    "MinorGCCount",
    "MinorGCTime",
    "OffHeapExecutionMemory",
    "OffHeapStorageMemory",
    "OffHeapUnifiedMemory",
    "OnHeapExecutionMemory",
    "OnHeapStorageMemory",
    "OnHeapUnifiedMemory",
    "ProcessTreeJVMRSSMemory",
    "ProcessTreeJVMVMemory",
    "ProcessTreeOtherRSSMemory",
    "ProcessTreeOtherVMemory",
    "ProcessTreePythonRSSMemory",
    "ProcessTreePythonVMemory",
    "TotalGCTime",
];

#[test]
fn a_time_that_is_not_known_yet_is_just_before_1970() {
    assert_eq!(shs_format::json::format_date(-1), "1969-12-31T23:59:59.999GMT");
}
