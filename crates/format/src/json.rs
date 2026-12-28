//! Dates the way Spark's REST API writes them, such as `2015-02-03T16:43:07.191GMT`, and maps that
//! keep their order.
use crate::proto::{ResourceEntry, TextEntry};
use serde::Serializer;
use std::ops::RangeInclusive;

pub fn format_date(ms: i64) -> String {
    let (days, ms) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    let (year, month, day) = civil(days);
    let (hour, minute, second) = (ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{:03}GMT", ms % 1000)
}

pub fn date<S: Serializer>(ms: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format_date(*ms))
}

/// The field is left out when there is no date, so `None` never gets here.
pub fn optional_date<S: Serializer>(ms: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format_date(ms.unwrap_or_default()))
}

pub fn text_map<S: Serializer>(entries: &[TextEntry], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_map(entries.iter().map(|entry| (&entry.key, &entry.value)))
}

pub fn resource_map<S: Serializer>(
    entries: &[ResourceEntry],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(entries.iter().map(|entry| (&entry.key, &entry.value)))
}

/// Reads `2026-12-24T19:56:34.683Z`, the only form of a date in reports about streaming queries.
pub fn streaming_time(text: &str) -> Option<i64> {
    let form = b"0000-00-00T00:00:00.000Z";
    let fits = |(byte, form): (u8, &u8)| match form {
        b'0' => byte.is_ascii_digit(),
        _ => byte == *form,
    };
    if text.len() != form.len() || !text.bytes().zip(form).all(fits) {
        return None;
    }
    let number = |from: usize, len: usize, allowed: RangeInclusive<i64>| {
        text[from..from + len].parse().ok().filter(|number| allowed.contains(number))
    };
    let (year, month) = (number(0, 4, 1..=9999)?, number(5, 2, 1..=12)?);
    let (start, next) = (days(year, month)?, days(year, month + 1)?);
    // Java takes the last day of a shorter month, as for 30 February.
    let day = (start + number(8, 2, 1..=31)? - 1).min(next - 1);
    let time = ((number(11, 2, 0..=24)? * 60 + number(14, 2, 0..=59)?) * 60
        + number(17, 2, 0..=59)?)
        * 1000
        + number(20, 3, 0..=999)?;
    // Java takes 24:00 as the end of the day, but no time after it.
    (time <= 86_400_000).then_some(day * 86_400_000 + time)
}

/// Days since 1970 to a date, after Howard Hinnant's `civil_from_days`.
pub fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year + year / 4 - year / 100);
    let shifted = (5 * day_of_year + 2) / 153; // months since March
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    (year + era * 400 + i64::from(month <= 2), month, day)
}

/// Days from 1970 to the start of a month, after Howard Hinnant's `days_from_civil`.
pub fn days(year: i64, month: i64) -> Option<i64> {
    let months = year.checked_mul(12)? + month - 3; // counted from March
    let (year, shifted) = (months.div_euclid(12), months.rem_euclid(12));
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * shifted + 2) / 5;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}
