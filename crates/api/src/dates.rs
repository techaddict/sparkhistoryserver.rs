//! Reads the dates in a query, after Spark's `SimpleDateParam`. Java is lenient here: numbers can
//! have any length, too large ones roll over, and what follows a complete date is ignored.

const DAY: i64 = 86_400_000;

/// Accepts `2015-02-03T16:42:40.000GMT` and `2015-02-03`. Milliseconds since 1970.
pub fn parse(text: &str) -> Option<i64> {
    let mut rest = text;
    let year = number(&mut rest)?;
    let month = after(&mut rest, '-')?;
    let day = days(year, month)? + after(&mut rest, '-')? - 1;
    let day = day.checked_mul(DAY)?;
    // Like Spark, take only the day when the rest is not a time with a zone.
    Some(day + time(rest).unwrap_or(0))
}

/// Days from 1970 to the start of a month, after Howard Hinnant's `days_from_civil`.
fn days(year: i64, month: i64) -> Option<i64> {
    let months = year.checked_mul(12)? + month - 3; // counted from March
    let (year, shifted) = (months.div_euclid(12), months.rem_euclid(12));
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * shifted + 2) / 5;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

/// `T16:42:40.000GMT`, in milliseconds since the start of the day in GMT.
fn time(mut rest: &str) -> Option<i64> {
    let hours = after(&mut rest, 'T')?;
    let minutes = hours * 60 + after(&mut rest, ':')?;
    let seconds = minutes * 60 + after(&mut rest, ':')?;
    let millis = seconds * 1000 + after(&mut rest, '.')?;
    Some(millis - zone(rest)?)
}

/// `GMT`, `+0100`, `GMT+01:00` or a common name, in milliseconds.
fn zone(text: &str) -> Option<i64> {
    let text = text.trim_start();
    let names = [
        ("GMT", 0),
        ("UTC", 0),
        ("EST", -5),
        ("EDT", -4),
        ("CST", -6),
        ("CDT", -5),
        ("MST", -7),
        ("MDT", -6),
        ("PST", -8),
        ("PDT", -7),
        ("CET", 1),
        ("CEST", 2),
    ];
    let named = names.iter().rev().find(|(name, _)| text.starts_with(name));
    let offset = match named {
        Some((_, hours)) if *hours != 0 => return Some(hours * 3_600_000),
        Some((name, _)) => &text[name.len()..],
        None => text,
    };
    let sign = match offset.chars().next() {
        Some('+') => 1,
        Some('-') => -1,
        _ => return named.map(|_| 0),
    };
    let digits: String = offset[1..]
        .chars()
        .filter(|c| *c != ':')
        .take_while(char::is_ascii_digit)
        .take(4)
        .collect();
    let digits: i64 = Some(digits).filter(|digits| digits.len() == 4)?.parse().ok()?;
    Some(sign * (digits / 100 * 60 + digits % 100) * 60_000)
}

/// The number that follows a sign.
fn after(rest: &mut &str, sign: char) -> Option<i64> {
    *rest = rest.strip_prefix(sign)?;
    number(rest)
}

fn number(rest: &mut &str) -> Option<i64> {
    let text = rest.trim_start_matches([' ', '\t']);
    let digits = text.strip_prefix('-').unwrap_or(text);
    let count = digits.bytes().take_while(u8::is_ascii_digit).count();
    let (number, after) = text.split_at(text.len() - digits.len() + count);
    *rest = after;
    // Java's own limit is higher, but no such date matters.
    number.parse().ok().filter(|_| count <= 9)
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
            ("2015-02-03T16:42:40.000PST", Some(1_423_010_560_000)),
            ("2015-02-03T16:42:40.000 GMT", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.0GMT", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.000", Some(1_422_921_600_000)),
            ("2015-02-03T16:42:40.000 0100", Some(1_422_921_600_000)),
            (" 2015-2-3x", Some(1_422_921_600_000)),
            ("2015-13-01", Some(1_451_606_400_000)),
            ("2015-02-30", Some(1_425_254_400_000)),
            ("2015-02", None),
            ("yesterday", None),
            ("", None),
        ] {
            assert_eq!(parse(text), expected, "{text}");
        }
    }
}
