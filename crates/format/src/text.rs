//! Numbers as text, the way Java and Spark's UI write them.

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
    let sign = if value < 0.0 { "-" } else { "" };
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
    fn sizes_and_durations_look_as_in_spark() {
        assert_eq!(
            [0, 2047, 2048, 3 << 20, 5 << 60, -1].map(bytes),
            ["0.0 B", "2047.0 B", "2.0 KiB", "3.0 MiB", "5.0 EiB", "-1.0 B"]
        );
        assert_eq!(
            [-5, 999, 1000, 1250, 60_000, 3_600_000, 3_618_000].map(duration),
            ["-5 ms", "999 ms", "1.0 s", "1.3 s", "1.0 m", "1.00 h", "1.00 h"]
        );
    }
}
