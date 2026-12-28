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

#[test]
fn reports_have_one_form_of_a_date() {
    use shs_format::json::streaming_time;
    assert_eq!(streaming_time("2026-12-24T19:56:34.683Z"), Some(1_798_142_194_683));
    assert_eq!(streaming_time("2026-12-31T24:00:00.000Z"), Some(1_798_761_600_000));
    // Java takes the last day of a shorter month.
    assert_eq!(
        streaming_time("2026-02-30T00:00:00.000Z"),
        streaming_time("2026-02-28T00:00:00.000Z")
    );
    assert_eq!(
        streaming_time("2028-02-31T00:00:00.000Z"),
        streaming_time("2028-02-29T00:00:00.000Z")
    );
    assert_eq!(
        streaming_time("2026-04-31T00:00:00.000Z"),
        streaming_time("2026-04-30T00:00:00.000Z")
    );
    for text in [
        "",
        "now",
        "2026-12-24T19:56:34Z",
        "é026-12-24T19:56:34.683Z",
        "0000-12-24T19:56:34.683Z",
        "2026-00-24T19:56:34.683Z",
        "2026-13-24T19:56:34.683Z",
        "2026-12-00T19:56:34.683Z",
        "2026-12-32T19:56:34.683Z",
        "2026-12-24T24:00:00.001Z",
        "2026-12-24T23:60:00.000Z",
        "2026-12-24T23:59:60.000Z",
        "2026x12x24x19:56:34.683Z",
        "2026-12-24T19:56:34.683",
        "2026-12-24T19:56:34.683Z ",
        "2026-12-24T+9:56:34.683Z",
    ] {
        assert_eq!(streaming_time(text), None, "{text}");
    }
}
