//! Reads the dates in a query, after Spark's `SimpleDateParam`.

/// Accepts `2015-02-03T16:42:40.000GMT` and `2015-02-03`. Milliseconds since 1970.
pub fn parse(text: &str) -> Option<i64> {
    let day = parse_day(text.get(..10)?)?;
    let Some(rest) = text[10..].strip_prefix('T') else { return Some(day) };
    // Like Spark, take only the day when the time is not complete.
    let Some(time) = parse_time(rest) else { return Some(day) };
    Some(day + time - parse_zone(rest.get(12..)?)?)
}

fn parse_day(text: &str) -> Option<i64> {
    let mut parts = text.split('-').map(number);
    let (year, month, day) = (parts.next()??, parts.next()??, parts.next()??);
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    // Days since 1970, after Howard Hinnant's `days_from_civil`.
    let year = if month <= 2 { year - 1 } else { year };
    let shifted = if month > 2 { month - 3 } else { month + 9 }; // months since March
    let day_of_year = (153 * shifted + 2) / 5 + day - 1;
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some((era * 146_097 + day_of_era - 719_468) * 86_400_000)
}

/// `16:42:40.000`
fn parse_time(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 12 || bytes[2] != b':' || bytes[5] != b':' || bytes[8] != b'.' {
        return None;
    }
    let part = |range| number(text.get(range)?);
    Some(((part(0..2)? * 60 + part(3..5)?) * 60 + part(6..8)?) * 1000 + part(9..12)?)
}

/// `GMT`, `UTC`, `+0100` or `GMT+01:00`, in milliseconds. Other zone names are not supported.
fn parse_zone(text: &str) -> Option<i64> {
    let offset = text.strip_prefix("GMT").or(text.strip_prefix("UTC")).unwrap_or(text);
    if offset.is_empty() {
        return (!text.is_empty()).then_some(0);
    }
    let sign = match offset.as_bytes()[0] {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let digits = number(&offset[1..].replacen(':', "", 1))?;
    (offset.len() >= 5).then_some(sign * (digits / 100 * 60 + digits % 100) * 60_000)
}

fn number(text: &str) -> Option<i64> {
    let digits = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| text.parse().ok()).flatten()
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn reads_what_spark_reads() {
        for (text, expected) in [
            ("1970-01-01", Some(0)),
            ("2015-02-10", Some(1_423_526_400_000)),
            ("2015-02-03T16:42:40.000GMT", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.123+0130", Some(1_422_976_360_123)),
            ("2015-02-03T16:42:40.000GMT-01:00", Some(1_422_985_360_000)),
            ("2015-02-03T16:42", Some(1_422_921_600_000)),
            ("3000-01-01", Some(32_503_680_000_000)),
            ("2015-02-03T16:42:40.000PST", None),
            ("2015-13-01", None),
            ("yesterday", None),
            ("", None),
        ] {
            assert_eq!(parse(text), expected, "{text}");
        }
    }
}
