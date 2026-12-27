//! Text as Spark's pages write it: escapes, dates and numbers.
use jiff::Timestamp;
use jiff::tz::TimeZone;
use maud::{Markup, PreEscaped};
use shs_format::text::clock_time;
use std::cmp::Ordering;
use std::fmt::Write;

/// Scala's `Utility.escape`. It also leaves out control characters.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '\n' | '\r' | '\t' | ' '.. => out.push(c),
            _ => {}
        }
    }
    out
}

/// Text from a log, for a page.
pub fn text(text: &str) -> Markup {
    PreEscaped(escape(text))
}

/// For a string in JavaScript: `StringEscapeUtils.escapeEcmaScript`.
pub fn escape_js(text: &str) -> String {
    escape_code(text, "\"'\\/")
}

/// `StringEscapeUtils.escapeJava`, for the graphs.
pub fn escape_java(text: &str) -> String {
    escape_code(text, "\"\\")
}

fn escape_code(text: &str, special: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            c if special.contains(c) => out.extend(['\\', c]),
            ' '..='\u{7f}' => out.push(c),
            c => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    write!(out, "\\u{unit:04X}").expect("a string takes all text");
                }
            }
        }
    }
    out
}

/// Java's `URLEncoder.encode`.
pub fn encode_url(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => {
                out.push(byte.into());
            }
            b' ' => out.push('+'),
            _ => write!(out, "%{byte:02X}").expect("a string takes all text"),
        }
    }
    out
}

/// Java's order of strings, by UTF-16 code units.
pub fn java_order(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Java's `Double.toString`, for numbers that are not negative.
pub fn double(value: f64) -> String {
    if value != 0.0 && !(1e-3..1e7).contains(&value) {
        let text = format!("{value:E}");
        let (digits, exponent) = text.split_once('E').unwrap_or((&text, "0"));
        let point = if digits.contains('.') { "" } else { ".0" };
        return format!("{digits}{point}E{exponent}");
    }
    format!("{value:?}")
}

/// Dates in the time zone of this server, as in Spark.
pub struct Clock(TimeZone);

impl Clock {
    pub fn system() -> Self {
        Self(TimeZone::system())
    }

    pub fn utc() -> Self {
        Self(TimeZone::UTC)
    }

    /// `2015/02/03 16:43:07`.
    pub fn date(&self, ms: i64) -> String {
        match Timestamp::from_millisecond(ms) {
            Ok(time) => time.to_zoned(self.0.clone()).strftime("%Y/%m/%d %H:%M:%S").to_string(),
            // Outside the years that the time zone library knows.
            Err(_) => clock_time(ms),
        }
    }

    /// Minutes ahead of UTC now.
    pub fn offset(&self) -> i32 {
        self.0.to_offset(Timestamp::now()).seconds() / 60
    }

    pub fn zone(&self) -> &str {
        self.0.iana_name().unwrap_or("UTC")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_as_java_and_scala_do() {
        assert_eq!(escape("<a href=\"x\">'&\u{1}\n"), "&lt;a href=&quot;x&quot;&gt;'&amp;\n");
        assert_eq!(escape_js("'\"/\\\n\u{1}é😀"), r#"\'\"\/\\\n\u0001\u00E9\uD83D\uDE00"#);
        assert_eq!(escape_java("'\"/\\"), r#"'\"/\\"#);
        assert_eq!(encode_url("Job Id (é)*"), "Job+Id+%28%C3%A9%29*");
    }

    #[test]
    fn numbers_look_as_in_java() {
        for (value, text) in [
            (0.0, "0.0"),
            (100.0, "100.0"),
            (33.33333333333333, "33.33333333333333"),
            (0.001, "0.001"),
            (0.0001, "1.0E-4"),
            (1.5e-5, "1.5E-5"),
            (1e7, "1.0E7"),
        ] {
            assert_eq!(double(value), text);
        }
    }

    #[test]
    fn dates_follow_the_time_zone() {
        let clock = Clock(TimeZone::fixed(jiff::tz::offset(-8)));
        assert_eq!(clock.date(1_422_981_787_191), "2015/02/03 08:43:07");
        assert_eq!(clock.offset(), -480);
        assert_eq!(Clock::utc().date(i64::MAX), clock_time(i64::MAX));
    }
}
