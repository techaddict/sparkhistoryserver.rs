//! The settings in a properties file, such as `spark-defaults.conf`, as Spark reads them.
use anyhow::{Context, Result, bail};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

pub struct Properties(BTreeMap<String, String>);

impl Properties {
    pub fn parse(text: &str) -> Result<Self> {
        let all = read(text)?;
        let filled = all.iter().map(|(name, value)| {
            // Hadoop has variables of its own, and Spark leaves them to it.
            let own = !name.starts_with("spark.hadoop.");
            (name.clone(), if own { fill(value, &all, &mut Vec::new()) } else { value.clone() })
        });
        Ok(Self(filled.collect()))
    }

    pub fn text(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// The settings whose names start with `prefix`, without it.
    pub fn under(&self, prefix: &str) -> HashMap<String, String> {
        let own = self.0.iter().filter_map(|(name, value)| {
            Some((name.strip_prefix(prefix)?.to_owned(), value.clone()))
        });
        own.collect()
    }

    pub fn number(&self, name: &str, default: i32) -> Result<i32> {
        let Some(value) = self.text(name) else { return Ok(default) };
        value.trim().parse().with_context(|| format!("{name} is {value:?}"))
    }

    pub fn flag(&self, name: &str, default: bool) -> Result<bool> {
        let Some(value) = self.text(name) else { return Ok(default) };
        let lower = value.trim().to_ascii_lowercase();
        lower.parse().with_context(|| format!("{name} is {value:?}"))
    }

    /// A size such as `10m`, or in bytes when it has no unit.
    pub fn bytes(&self, name: &str, default: i64) -> Result<i64> {
        let Some(value) = self.text(name) else { return Ok(default) };
        let lower = value.to_ascii_lowercase();
        let (sign, size) = lower.strip_prefix('-').map_or((1, &lower[..]), |size| (-1, size));
        let (number, unit) = size.split_at(size.trim_end_matches(char::is_alphabetic).len());
        let shift = match unit {
            "" | "b" => 0,
            "k" | "ki" | "kb" | "kib" => 10,
            "m" | "mi" | "mb" | "mib" => 20,
            "g" | "gi" | "gb" | "gib" => 30,
            "t" | "ti" | "tb" | "tib" => 40,
            "p" | "pi" | "pb" | "pib" => 50,
            _ => bail!("{name} is {value:?}"),
        };
        // Rust would take a sign.
        let number = Some(number).filter(|number| !number.starts_with(['+', '-']));
        let number = number.and_then(|number| number.parse::<i64>().ok());
        let bytes = number.and_then(|number| number.checked_mul(sign << shift));
        bytes.with_context(|| format!("{name} is {value:?}"))
    }

    /// A time such as `10s`, or in seconds when it has no unit.
    pub fn time(&self, name: &str, default: Duration) -> Result<Duration> {
        let Some(value) = self.text(name) else { return Ok(default) };
        let lower = value.trim().to_ascii_lowercase();
        let (number, unit) = lower.split_at(lower.trim_end_matches(char::is_alphabetic).len());
        let micros = match unit {
            "us" => 1,
            "ms" => 1000,
            "" | "s" => 1_000_000,
            "m" | "min" => 60_000_000,
            "h" => 3_600_000_000,
            "d" => 86_400_000_000,
            _ => bail!("{name} is {value:?}"),
        };
        // Rust would take a plus sign.
        let number = Some(number).filter(|number| !number.starts_with('+'));
        let number = number.and_then(|number| number.parse::<u64>().ok());
        let number = number.with_context(|| format!("{name} is {value:?}"))?;
        Ok(Duration::from_micros(number.saturating_mul(micros)))
    }
}

/// Puts other settings and the environment in place of `${spark.name}` and `${env:NAME}`, as Spark's
/// `ConfigReader`. What is not there stays, and so does a value that `within` already has.
fn fill(value: &str, all: &BTreeMap<String, String>, within: &mut Vec<String>) -> String {
    let (mut filled, mut rest) = (String::new(), value);
    while let Some(start) = rest.find("${") {
        filled.push_str(&rest[..start]);
        rest = &rest[start..];
        let name = rest.find('}').map(|end| &rest[2..end]);
        let name = name.filter(|name| !name.is_empty() && !name.contains(char::is_whitespace));
        let Some(name) = name else {
            filled.push_str("${");
            rest = &rest[2..];
            continue;
        };
        let found = match name.strip_prefix("env:") {
            Some(name) => std::env::var(name).ok(),
            // Spark also makes each setting a system property.
            None => Some(name.strip_prefix("system:").unwrap_or(name))
                .filter(|name| name.starts_with("spark."))
                .and_then(|name| all.get(name).cloned()),
        };
        match found.filter(|_| !within.iter().any(|outer| outer == name)) {
            Some(found) => {
                within.push(name.to_owned());
                filled.push_str(&fill(&found, all, within));
                within.pop();
            }
            None => filled.push_str(&rest[..name.len() + 3]),
        }
        rest = &rest[name.len() + 3..];
    }
    filled + rest
}

/// After Java's `Properties.load`.
fn read(text: &str) -> Result<BTreeMap<String, String>> {
    let blank = |c: char| matches!(c, ' ' | '\t' | '\x0c');
    // A backslash hides what follows it.
    let end = |text: &str, stop: &dyn Fn(char) -> bool| {
        let mut hidden = false;
        let end = text.find(|c| {
            let found = !hidden && stop(c);
            hidden = !hidden && c == '\\';
            found
        });
        end.unwrap_or(text.len())
    };
    let mut settings = BTreeMap::new();
    let text = text.replace("\r\n", "\n");
    let mut lines = text.split(['\n', '\r']).map(|line| line.trim_start_matches(blank));
    while let Some(first) = lines.next() {
        if first.starts_with(['#', '!']) {
            continue;
        }
        let mut line = first.to_owned();
        // An odd number of backslashes at its end joins a line with the next one.
        while line.bytes().rev().take_while(|byte| *byte == b'\\').count() % 2 == 1 {
            line.pop();
            let Some(next) = lines.next() else { break };
            line.push_str(next);
        }
        if line.is_empty() {
            continue;
        }
        let (key, value) = line.split_at(end(&line, &|c| blank(c) || c == '=' || c == ':'));
        let value = value.trim_start_matches(blank);
        let value = value.strip_prefix(['=', ':']).unwrap_or(value).trim_start_matches(blank);
        // Spark takes the blanks off the end too, but not an escaped line end.
        let value = unescape(value)?;
        let value = value.trim_matches(|c| c <= ' ' && c != '\r' && c != '\n');
        settings.insert(unescape(key)?, value.to_owned());
    }
    Ok(settings)
}

fn unescape(text: &str) -> Result<String> {
    let mut units = Vec::new(); // a letter can be two escapes, one for each UTF-16 unit
    let mut rest = text.chars();
    while let Some(mut c) = rest.next() {
        if c == '\\' {
            c = match rest.next() {
                Some('u') => {
                    let digits = rest.as_str().get(..4).unwrap_or_default();
                    let code = digits.bytes().all(|digit| digit.is_ascii_hexdigit());
                    let code = u16::from_str_radix(digits, 16).ok().filter(|_| code);
                    units.push(code.with_context(|| format!("malformed \\u in {text:?}"))?);
                    rest = rest.as_str()[4..].chars();
                    continue;
                }
                Some('t') => '\t',
                Some('n') => '\n',
                Some('r') => '\r',
                Some('f') => '\x0c',
                Some(other) => other,
                None => break,
            };
        }
        units.extend_from_slice(c.encode_utf16(&mut [0; 2]));
    }
    Ok(String::from_utf16_lossy(&units))
}
