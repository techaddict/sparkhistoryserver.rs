//! The settings of Spark's history server that change its pages.
use anyhow::Result;
use shs_replay::properties::Properties;

#[derive(Debug, Clone)]
pub struct Settings {
    pub title: String,
    pub max_applications: i32,
    pub timeline: bool,
    /// These can be below 0, which the pages then name as the limit. They show nothing, as for 0.
    pub timeline_jobs: i32,
    pub timeline_stages: i32,
    pub timeline_tasks: i32,
    pub timeline_executors: i32,
    /// Whether the table of SQL queries puts those that another query started below that one.
    pub group_queries: bool,
    /// How many reports the page of a streaming query shows.
    pub streaming_reports: i32,
    /// More charts for that page, by the names of the metrics in small letters.
    pub streaming_metrics: Vec<String>,
    /// The path under which a proxy shows this server, whatever a request says.
    pub proxy_base: Option<String>,
    /// The folder with the server's own log, as Spark's scripts set it in `SPARK_LOG_DIR`.
    /// Without one, the log page shows the server's last messages.
    pub log_dir: Option<String>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            title: "History Server".into(),
            max_applications: i32::MAX,
            timeline: true,
            timeline_jobs: 500,
            timeline_stages: 500,
            timeline_tasks: 1000,
            timeline_executors: 250,
            group_queries: true,
            streaming_reports: 100,
            streaming_metrics: Vec::new(),
            proxy_base: None,
            log_dir: None,
        }
    }
}

impl Settings {
    /// Reads the text of a properties file, such as `spark-defaults.conf`. Other settings are
    /// ignored.
    pub fn from_properties(text: &str) -> Result<Self> {
        let properties = Properties::parse(text)?;
        let default = Self::default();
        let most = |what: &str, default: i32| {
            properties.number(&format!("spark.ui.timeline.{what}.maximum"), default)
        };
        Ok(Self {
            title: properties.text("spark.history.ui.title").unwrap_or(&default.title).into(),
            max_applications: properties
                .number("spark.history.ui.maxApplications", default.max_applications)?,
            timeline: properties.flag("spark.ui.timelineEnabled", default.timeline)?,
            timeline_jobs: most("jobs", default.timeline_jobs)?,
            timeline_stages: most("stages", default.timeline_stages)?,
            timeline_tasks: most("tasks", default.timeline_tasks)?,
            timeline_executors: most("executors", default.timeline_executors)?,
            group_queries: properties
                .flag("spark.ui.groupSQLSubExecutionEnabled", default.group_queries)?,
            streaming_reports: properties.number(
                "spark.sql.streaming.ui.retainedProgressUpdates",
                default.streaming_reports,
            )?,
            streaming_metrics: properties
                .text("spark.sql.streaming.ui.enabledCustomMetricList")
                .map(|names| {
                    let names = names.split(',').map(|name| name.trim().to_lowercase());
                    names.filter(|name| !name.is_empty()).collect()
                })
                .unwrap_or_default(),
            proxy_base: properties.text("spark.ui.proxyBase").map(str::to_owned),
            log_dir: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Settings;

    #[test]
    fn reads_the_settings_of_spark() {
        let text = "# pages\nspark.history.ui.title  Our jobs\nspark.ui.timeline.jobs.maximum=7\n\
                    spark.ui.retainedJobs 5\n";
        let settings = Settings::from_properties(text).unwrap();
        assert_eq!((settings.title.as_str(), settings.timeline_jobs), ("Our jobs", 7));
        assert_eq!(settings.timeline_stages, 500);
        assert!(Settings::from_properties("spark.ui.timelineEnabled maybe").is_err());
        let odd = "spark.ui.timelineEnabled TRUE\nspark.ui.timeline.tasks.maximum -1\n\
                   spark.history.ui.maxApplications -1\n";
        let odd = Settings::from_properties(odd).unwrap();
        assert_eq!((odd.timeline, odd.timeline_tasks, odd.max_applications), (true, -1, -1));
        let queries = "spark.ui.groupSQLSubExecutionEnabled false\n\
                       spark.sql.streaming.ui.retainedProgressUpdates 5\n\
                       spark.sql.streaming.ui.enabledCustomMetricList oneCount, Two, ,\n";
        let queries = Settings::from_properties(queries).unwrap();
        assert_eq!((queries.group_queries, queries.streaming_reports), (false, 5));
        assert_eq!(queries.streaming_metrics, ["onecount", "two"]);
    }
}
