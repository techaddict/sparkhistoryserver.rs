//! Hadoop's settings, from its files and from ours. The crate for HDFS reads the files too, but knows
//! neither `${...}` nor `xi:include`.
use anyhow::{Context, Result, bail, ensure};
use regex::Regex;
use roxmltree::{Document, Node, ParsingOptions};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

/// As in Hadoop, for values with values in them.
const MOST_ROUNDS: usize = 20;
/// Files that include each other would never end.
const DEEPEST: usize = 10;

pub struct Settings(HashMap<String, String>);

impl Settings {
    /// `own` comes before the files of `HADOOP_CONF_DIR`.
    pub fn read(own: &HashMap<String, String>) -> Result<Self> {
        let dir = std::env::var_os("HADOOP_CONF_DIR").map(PathBuf::from).or_else(|| {
            std::env::var_os("HADOOP_HOME").map(|home| Path::new(&home).join("etc/hadoop"))
        });
        Self::from_dir(dir.as_deref(), own)
    }

    fn from_dir(dir: Option<&Path>, own: &HashMap<String, String>) -> Result<Self> {
        let mut found = Found::default();
        for file in ["core-site.xml", "hdfs-site.xml"] {
            let file = dir.map(|dir| dir.join(file)).filter(|file| file.exists());
            file.map(|file| read_file(&file, DEEPEST, &mut found)).transpose()?;
        }
        // Spark sets these in a way that also replaces final ones.
        let mut all = found.values;
        all.extend(own.clone());
        let filled = all.iter().map(|(name, value)| (name.clone(), fill(value, &all)));
        Ok(Self(filled.collect()))
    }

    /// Without blanks around it, and `None` when it is empty.
    pub fn get(&self, name: &str) -> Result<Option<&str>> {
        let value = self.0.get(name).map(|value| value.trim()).filter(|value| !value.is_empty());
        if let Some(missing) = value.and_then(|value| VARIABLE.find(value)) {
            let missing = missing.as_str();
            bail!(
                "{name} has {missing}, which is neither in Hadoop's settings nor the environment"
            );
        }
        Ok(value)
    }

    /// All settings, if those with names that start in one of these ways have a value.
    pub fn all(&self, needed: &[&str]) -> Result<impl Iterator<Item = (&str, &str)>> {
        for name in self.0.keys().filter(|name| needed.iter().any(|start| name.starts_with(start)))
        {
            self.get(name)?;
        }
        Ok(self.0.iter().map(|(name, value)| (name.as_str(), value.trim())))
    }
}

static VARIABLE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{([^}$\s]+)\}").expect("the pattern is valid"));

/// Puts other settings and the environment in place of `${...}`. What is not there stays.
fn fill(value: &str, all: &HashMap<String, String>) -> String {
    let mut value = value.to_owned();
    for _ in 0..MOST_ROUNDS {
        let found = VARIABLE.captures_iter(&value).find_map(|found| {
            let name = &found[1];
            let other = match name.strip_prefix("env.") {
                Some(name) => {
                    let (name, default) = match name.split_once('-') {
                        Some((name, default)) => (name.trim_end_matches(':'), Some(default)),
                        None => (name, None),
                    };
                    let given = std::env::var(name).ok().filter(|given| !given.is_empty());
                    given.or(default.map(str::to_owned))
                }
                None => all.get(name).cloned(),
            };
            Some((found.get(0)?.range(), other?))
        });
        let Some((range, other)) = found else { break };
        value.replace_range(range, &other);
    }
    value
}

#[derive(Default)]
struct Found {
    values: HashMap<String, String>,
    /// The names of those that no later value replaces.
    finals: HashSet<String>,
}

/// A later value replaces an earlier one, unless that is final.
fn read_file(path: &Path, deeper: usize, found: &mut Found) -> Result<()> {
    let context = || format!("read {}", path.display());
    let text = std::fs::read_to_string(path).with_context(context)?;
    let base = path.parent().unwrap_or(Path::new(""));
    // Files can also be included as entities.
    static ENTITY: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"<!ENTITY\s+\S+\s+SYSTEM\s+["']([^"']+)["']"#).expect("the pattern is valid")
    });
    let entities = ENTITY.captures_iter(&text).map(|found| {
        let name = found[1].to_owned();
        let text = std::fs::read_to_string(base.join(local(&name)));
        text.map(|text| (name.clone(), text)).with_context(|| format!("read {name}"))
    });
    let entities = entities.collect::<Result<HashMap<_, _>>>().with_context(context)?;
    let resolver = |_: Option<&str>, name: &str| Ok(entities.get(name).map(String::as_str));
    let options =
        ParsingOptions { allow_dtd: true, entity_resolver: Some(&resolver), ..Default::default() };
    let document = Document::parse_with_options(&text, options).with_context(context)?;
    add(document.root_element(), base, deeper, found).with_context(context)
}

fn add(parent: Node, base: &Path, deeper: usize, found: &mut Found) -> Result<()> {
    for node in parent.children() {
        match node.tag_name().name() {
            "property" => {
                let text = |name| {
                    let node = node.children().find(|node| node.tag_name().name() == name)?;
                    node.text()
                };
                let Some(name) = text("name").map(|name| name.trim().to_owned()) else { continue };
                if let Some(value) = text("value").filter(|_| !found.finals.contains(&name)) {
                    found.values.insert(name.clone(), value.to_owned());
                }
                if text("final") == Some("true") {
                    found.finals.insert(name);
                }
            }
            "configuration" => add(node, base, deeper, found)?,
            "include" => {
                let name = node.attribute("href").context("an include has no href")?;
                let file = base.join(local(name));
                let fallback = node.children().find(|node| node.tag_name().name() == "fallback");
                ensure!(deeper > 0, "too many files include each other");
                match fallback {
                    Some(fallback) if !file.exists() => add(fallback, base, deeper, found)?,
                    _ => read_file(&file, deeper - 1, found)?,
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn local(name: &str) -> &str {
    let name = name.strip_prefix("file:").unwrap_or(name);
    // `file:///a` is the same as `file:/a`.
    name.strip_prefix("//").unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hadoops_files_can_include_others_and_have_variables() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, text: &str| {
            std::fs::write(dir.path().join(name), text).unwrap();
        };
        let property =
            |name, value| format!("<property><name>{name}</name><value>{value}</value></property>");
        let other = dir.path().join("other.xml");
        write(
            "core-site.xml",
            &format!(
                "<!DOCTYPE configuration [<!ENTITY more SYSTEM \"more.xml\">]>\
                 <configuration xmlns:xi=\"http://www.w3.org/2001/XInclude\">\
                 <xi:include href=\"file://{}\"/>{}&more;{}\
                 <xi:include href=\"none.xml\"><xi:fallback>{}</xi:fallback></xi:include>\
                 </configuration>",
                other.display(),
                property("fs.defaultFS", "hdfs://${name}:${port}"),
                property("b", "${env.SHS_NONE:-x}${env.SHS_NONE-y} ${env.CARGO_PKG_NAME}"),
                property("fallback", "1"),
            ),
        );
        write("more.xml", &property("port", "\n 9000 "));
        write(
            "other.xml",
            &format!(
                "<configuration>{}{}{}</configuration>",
                property("name", "host"),
                property("self", "${self}"),
                property("dir", "${none}/a")
            ),
        );
        write(
            "hdfs-site.xml",
            &format!("<configuration>{}</configuration>", property("name", "${own}")),
        );
        let own = HashMap::from([("own".to_owned(), "mine".to_owned())]);
        let read = || Settings::from_dir(Some(dir.path()), &own);
        let settings = read().unwrap();
        let get = |name| settings.get(name).unwrap().unwrap();
        assert_eq!(get("b"), "xy shs-storage");
        assert_eq!((get("name"), get("fallback"), get("port")), ("mine", "1", "9000"));
        assert_eq!(get("fs.defaultFS").replace(['\n', ' '], ""), "hdfs://mine:9000");
        assert!(settings.get("none").unwrap().is_none());
        // This only matters to who needs it.
        let error = settings.get("dir").unwrap_err().to_string();
        assert!(error.starts_with("dir has ${none}, which is neither in"), "{error}");
        assert!(settings.get("self").is_err());
        assert!(settings.all(&["fs."]).is_ok() && settings.all(&["fs.", "di"]).is_err());

        std::fs::remove_file(&other).unwrap();
        let error = format!("{:#}", read().err().unwrap());
        assert!(error.contains("core-site.xml: read ") && error.contains("other.xml"), "{error}");
        write("other.xml", "<configuration><include href=\"core-site.xml\"/></configuration>");
        let error = format!("{:#}", read().err().unwrap());
        assert!(error.ends_with("too many files include each other"), "{error}");
    }

    /// As Hadoop does it, also with a setting that has no value.
    #[test]
    fn a_final_setting_is_not_replaced_by_a_later_file() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, properties: &[&str]| {
            let properties = properties.iter().map(|text| format!("<property>{text}</property>"));
            let text = format!("<configuration>{}</configuration>", properties.collect::<String>());
            std::fs::write(dir.path().join(name), text).unwrap();
        };
        write(
            "core-site.xml",
            &[
                "<name>a</name><value>1</value><final>true</final>",
                "<name>a</name><value>2</value>",
                "<name>b</name><value>1</value><final>false</final>",
                "<name>c</name><final>true</final>",
                "<name>own</name><value>1</value><final>true</final>",
            ],
        );
        let later =
            ["a", "b", "c", "own"].map(|name| format!("<name>{name}</name><value>3</value>"));
        write("hdfs-site.xml", &later.each_ref().map(String::as_str));
        let own = HashMap::from([("own".to_owned(), "mine".to_owned())]);
        let settings = Settings::from_dir(Some(dir.path()), &own).unwrap();
        let found = ["a", "b", "c", "own"].map(|name| settings.get(name).unwrap());
        assert_eq!(found, [Some("1"), Some("3"), None, Some("mine")]);
    }
}
