//! Text and numbers, the way Java and Spark's UI write and order them.
use crate::json::{civil, format_date};
use std::cmp::Ordering;

/// Java's order of strings, by UTF-16 code units.
pub fn java_order(a: &str, b: &str) -> Ordering {
    let mut same = a.as_bytes().iter().zip(b.as_bytes()).take_while(|(a, b)| a == b).count();
    while !a.is_char_boundary(same) || !b.is_char_boundary(same) {
        same -= 1;
    }
    a[same..].encode_utf16().cmp(b[same..].encode_utf16())
}

/// Java's `%.<decimals>f`. It rounds the shortest decimal form of the number, half up.
pub fn fixed(value: f64, decimals: usize) -> String {
    let text = format!("{:?}", value.abs());
    let text = if text.contains('e') { format!("{}", value.abs()) } else { text };
    let (whole, part) = text.split_once('.').unwrap_or((&text, ""));
    let mut digits: Vec<u8> = whole.bytes().chain(part.bytes()).collect();
    let keep = whole.len() + decimals;
    let round_up = digits.get(keep).is_some_and(|digit| *digit >= b'5');
    digits.resize(keep, b'0');
    if round_up {
        let nines = digits.iter().rev().take_while(|digit| **digit == b'9').count();
        let end = keep - nines;
        digits[end..].fill(b'0');
        match end {
            0 => digits.insert(0, b'1'),
            _ => digits[end - 1] += 1,
        }
    }
    let part = digits.split_off(digits.len() - decimals);
    let sign = if value.is_sign_negative() { "-" } else { "" };
    let text = |digits: Vec<u8>| String::from_utf8(digits).unwrap_or_default();
    match decimals {
        0 => format!("{sign}{}", text(digits)),
        _ => format!("{sign}{}.{}", text(digits), text(part)),
    }
}

/// With a comma after each three digits.
pub fn grouped(value: i64) -> String {
    let digits = value.unsigned_abs().to_string();
    let mut text = String::from(if value < 0 { "-" } else { "" });
    for (position, digit) in digits.char_indices() {
        if position > 0 && (digits.len() - position).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// `Utils.bytesToString` in Spark.
pub fn bytes(size: i64) -> String {
    let units = ["EiB", "PiB", "TiB", "GiB", "MiB", "KiB", "B"];
    let mut unit = 0;
    while unit < 6 && i128::from(size) < 2 << (60 - 10 * unit) {
        unit += 1;
    }
    let scale = (1_i64 << (60 - 10 * unit)) as f64;
    format!("{} {}", fixed(size as f64 / scale, 1), units[unit])
}

/// `Utils.msDurationToString` in Spark, for metrics. It computes with 32-bit numbers.
pub fn duration(ms: i64) -> String {
    let part = |of: f32, decimals| fixed(f64::from(ms as f32 / of), decimals);
    match ms {
        ..1_000 => format!("{ms} ms"),
        1_000..60_000 => format!("{} s", part(1e3, 1)),
        60_000..3_600_000 => format!("{} m", part(6e4, 1)),
        _ => format!("{} h", part(3.6e6, 2)),
    }
}

/// `UIUtils.formatDuration` in Spark, for most of its pages.
pub fn short_duration(ms: i64) -> String {
    let seconds = ms as f64 / 1e3;
    match ms {
        ..100 => format!("{ms} ms"),
        100..1_000 => format!("{} s", fixed(seconds, 1)),
        1_000..60_000 => format!("{} s", fixed(seconds, 0)),
        60_000..600_000 => format!("{} min", fixed(seconds / 60.0, 1)),
        600_000..3_600_000 => format!("{} min", fixed(seconds / 60.0, 0)),
        _ => format!("{} h", fixed(seconds / 60.0 / 60.0, 1)),
    }
}

/// `UIUtils.formatDate` in Spark: `2015/02/03 16:43:07`, in GMT.
pub fn clock_time(ms: i64) -> String {
    let text = format_date(ms).replace('-', "/").replace('T', " ");
    text.split('.').next().unwrap_or_default().to_owned()
}

/// Java's `Date.toString`: `Tue Feb 03 16:43:07 UTC 2015`.
pub fn java_date(ms: i64) -> String {
    let days = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    let months =
        ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let days_since_1970 = ms.div_euclid(86_400_000);
    let day = days[days_since_1970.rem_euclid(7) as usize];
    let (year, month, date) = civil(days_since_1970);
    let text = clock_time(ms);
    let time = text.split(' ').nth(1).unwrap_or_default();
    format!("{day} {} {date:02} {time} UTC {year}", months[month as usize - 1])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_look_as_in_java() {
        for (value, decimals, text) in [
            (0.25, 1, "0.3"),
            (1.45, 1, "1.5"),
            (99.96, 1, "100.0"),
            (-9.95, 1, "-10.0"),
            (0.0, 1, "0.0"),
            (7.0, 0, "7"),
            (1e22, 1, "10000000000000000000000.0"),
            (1e-7, 2, "0.00"),
        ] {
            assert_eq!(fixed(value, decimals), text);
        }
        assert_eq!([0, 999, 1000, -1234567].map(grouped), ["0", "999", "1,000", "-1,234,567"]);
    }

    #[test]
    fn strings_have_the_order_of_java() {
        // By UTF-8 the first two would be the other way round.
        let sorted = ["😀", "\u{ff21}", "\u{ff21}b", "\u{ff22}"];
        assert!(sorted.is_sorted_by(|a, b| java_order(a, b).is_lt()));
        // Both start with the same byte, so the common part ends within a character.
        assert!(java_order("aé", "aè").is_gt());
        assert!(java_order("aé", "aé").is_eq());
    }

    #[test]
    fn sizes_and_durations_look_as_in_spark() {
        assert_eq!(
            [0, 2047, 2048, 3 << 20, 5 << 60, -1].map(bytes),
            ["0.0 B", "2047.0 B", "2.0 KiB", "3.0 MiB", "5.0 EiB", "-1.0 B"]
        );
        assert_eq!(
            [-5, 999, 1000, 1250, 60_000, 3_600_000, 3_618_000].map(duration),
            ["-5 ms", "999 ms", "1.0 s", "1.3 s", "1.0 m", "1.00 h", "1.00 h"]
        );
        assert_eq!(
            [99, 100, 1_500, 59_999, 90_000, 630_000, 5_400_000].map(short_duration),
            ["99 ms", "0.1 s", "2 s", "60 s", "1.5 min", "11 min", "1.5 h"]
        );
    }

    #[test]
    fn dates_look_as_in_java() {
        assert_eq!(clock_time(1_422_981_787_191), "2015/02/03 16:43:07");
        assert_eq!(java_date(1_422_981_787_191), "Tue Feb 03 16:43:07 UTC 2015");
        assert_eq!(java_date(-1), "Wed Dec 31 23:59:59 UTC 1969");
    }
}
