//! The settings of Spark's history server that change its pages.
use anyhow::{Context, Result};
use shs_replay::limits::properties;

#[derive(Debug, Clone)]
pub struct Settings {
    pub title: String,
    pub max_applications: i32,
    pub timeline: bool,
    pub timeline_jobs: usize,
    pub timeline_stages: usize,
    pub timeline_tasks: usize,
    pub timeline_executors: usize,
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
        }
    }
}

impl Settings {
    /// Reads the text of a properties file, such as `spark-defaults.conf`. Other settings are
    /// ignored.
    pub fn from_properties(text: &str) -> Result<Self> {
        let mut settings = Self::default();
        for (key, value) in properties(text) {
            let bad = || format!("{key} is {value:?}");
            match key {
                "spark.history.ui.title" => settings.title = value.into(),
                "spark.history.ui.maxApplications" => {
                    settings.max_applications = value.parse().with_context(bad)?;
                }
                "spark.ui.timelineEnabled" => {
                    settings.timeline = value.parse().with_context(bad)?;
                }
                "spark.ui.timeline.jobs.maximum" => {
                    settings.timeline_jobs = value.parse().with_context(bad)?;
                }
                "spark.ui.timeline.stages.maximum" => {
                    settings.timeline_stages = value.parse().with_context(bad)?;
                }
                "spark.ui.timeline.tasks.maximum" => {
                    settings.timeline_tasks = value.parse().with_context(bad)?;
                }
                "spark.ui.timeline.executors.maximum" => {
                    settings.timeline_executors = value.parse().with_context(bad)?;
                }
                _ => {}
            }
        }
        Ok(settings)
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
    }
}
