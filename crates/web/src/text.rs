//! Text as Spark's pages write it: escapes, dates and numbers.
use jiff::Timestamp;
use jiff::tz::TimeZone;
use maud::{Markup, PreEscaped};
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
    escape_code(text.encode_utf16(), "\"'\\/")
}

/// `StringEscapeUtils.escapeJson`.
pub fn escape_json(text: &str) -> String {
    escape_code(text.encode_utf16(), "\"\\/").replace('\u{7f}', "\\u007F")
}

/// `StringEscapeUtils.escapeJava`, for the graphs.
pub fn escape_java(text: &str) -> String {
    escape_java_units(text.encode_utf16())
}

/// For text that can be cut inside a character, as in Java.
pub fn escape_java_units(units: impl Iterator<Item = u16>) -> String {
    escape_code(units, "\"\\")
}

fn escape_code(units: impl Iterator<Item = u16>, special: &str) -> String {
    let mut out = String::with_capacity(units.size_hint().0);
    for unit in units {
        // Those above are never written as they are.
        let c = u8::try_from(unit).map_or('\u{ff}', char::from);
        match c {
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            c if special.contains(c) => out.extend(['\\', c]),
            ' '..='\u{7f}' => out.push(c),
            _ => write!(out, "\\u{unit:04X}").expect("a string takes all text"),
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

/// Java's `Double.toString`.
pub fn double(value: f64) -> String {
    if value.is_infinite() {
        return if value > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if value.is_nan() {
        return "NaN".into();
    }
    if value != 0.0 && !(1e-3..1e7).contains(&value.abs()) {
        let text = format!("{value:E}");
        let (digits, exponent) = text.split_once('E').unwrap_or((&text, "0"));
        let point = if digits.contains('.') { "" } else { ".0" };
        return format!("{digits}{point}E{exponent}");
    }
    format!("{value:?}")
}

/// `formatDurationVerbose` in Spark, such as `5 seconds 35 ms`.
pub fn long_duration(ms: i64) -> String {
    const SECOND: i64 = 1000;
    const MINUTE: i64 = 60 * SECOND;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;
    const WEEK: i64 = 7 * DAY;
    const YEAR: i64 = 365 * DAY;
    let part = |count: i64, unit: &str| match count {
        0 => String::new(),
        1 => format!("1 {unit}"),
        _ => format!("{count} {unit}s"),
    };
    let ms_part = match ms {
        SECOND.. if ms % SECOND == 0 => String::new(),
        _ => format!("{} ms", ms % SECOND),
    };
    let seconds = part(ms % MINUTE / SECOND, "second");
    let minutes = part(ms % HOUR / MINUTE, "minute");
    let hours = part(ms % DAY / HOUR, "hour");
    let days = part(ms % WEEK / DAY, "day");
    let weeks = part(ms % YEAR / WEEK, "week");
    match ms {
        ..SECOND => ms_part,
        SECOND..MINUTE => format!("{seconds} {ms_part}"),
        MINUTE..HOUR => format!("{minutes} {seconds}"),
        HOUR..DAY => format!("{hours} {minutes} {seconds}"),
        DAY..WEEK => format!("{days} {hours} {minutes}"),
        WEEK..YEAR => format!("{weeks} {days} {hours}"),
        _ => format!("{} {weeks} {days}", part(ms / YEAR, "year")),
    }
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
        // The calendar repeats after 400 years, and the library knows the years up to 9999.
        const PERIOD: i64 = 146_097 * 86_400_000;
        let (first, last) = (Timestamp::MIN.as_millisecond(), Timestamp::MAX.as_millisecond());
        let periods = match ms {
            ms if ms > last => (ms - last) / PERIOD + 1,
            ms if ms < first => (ms - first) / PERIOD - 1,
            _ => 0,
        };
        let time = Timestamp::from_millisecond(ms - periods * PERIOD).expect("a known year");
        let time = time.to_zoned(self.0.clone());
        // Java counts the years before 1 backwards, and puts a sign before more than four digits.
        let year = i64::from(time.year()) + periods * 400;
        let year = if year < 1 { 1 - year } else { year };
        let sign = if year > 9999 { "+" } else { "" };
        format!("{sign}{year:04}{}", time.strftime("/%m/%d %H:%M:%S"))
    }

    /// `16:43:07.191`.
    pub fn time(&self, ms: i64) -> String {
        let date = self.date(ms);
        let (_, time) = date.split_once(' ').unwrap_or_default();
        format!("{time}.{:03}", ms.rem_euclid(1000))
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
        assert_eq!(escape_java("\u{7f}"), "\u{7f}");
        assert_eq!(escape_json("\u{7f}é"), r"\u007F\u00E9");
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
            (-12.5, "-12.5"),
            (-1.5e-5, "-1.5E-5"),
            (-1e7, "-1.0E7"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
            (-f64::NAN, "NaN"),
        ] {
            assert_eq!(double(value), text);
        }
    }

    #[test]
    fn long_durations_have_up_to_three_units() {
        for (ms, text) in [
            (-5, "-5 ms"),
            (0, "0 ms"),
            (999, "999 ms"),
            (1000, "1 second "),
            (62_003, "1 minute 2 seconds"),
            (7_325_004, "2 hours 2 minutes 5 seconds"),
            (86_400_000, "1 day  "),
            (694_800_000, "1 week 1 day 1 hour"),
            // The weeks are those of the year, and the days those of all weeks.
            (34_300_800_000, "1 year 4 weeks 5 days"),
        ] {
            assert_eq!(long_duration(ms), text);
        }
    }

    #[test]
    fn dates_follow_the_time_zone() {
        let clock = Clock(TimeZone::fixed(jiff::tz::offset(-8)));
        assert_eq!(clock.date(1_422_981_787_191), "2015/02/03 08:43:07");
        assert_eq!(clock.offset(), -480);
        for (ms, text) in [
            (253_402_300_800_000, "9999/12/31 16:00:00"),
            (253_402_329_600_000, "+10000/01/01 00:00:00"),
            (-62_135_568_000_000, "0001/01/01 00:00:00"),
            (-62_135_568_000_001, "0001/12/31 23:59:59"),
            (i64::MAX, "+292278994/08/16 23:12:55"),
            (i64::MIN, "+292275056/05/16 08:47:04"),
        ] {
            assert_eq!(clock.date(ms), text, "{ms}");
        }
    }
}
