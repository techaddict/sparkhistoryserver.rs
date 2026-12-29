use shs_replay::properties::Properties;
use std::time::Duration;

/// Java 21 reads the same from these files.
#[test]
fn reads_properties_like_java() {
    for (text, key, value) in [
        (r"title caf\u00e9 \uD83D\uDE00", "title", "café 😀"),
        (r"a\=\:\ b = \tx\qy\\ ", "a=: b", r"xqy\"),
        ("a = = b", "a", "= b"),
        ("a\x0cb\u{a0}", "a", "b\u{a0}"),
        ("a one\\\r\n   two\\\n\tthree", "a", "onetwothree"),
        ("a one\\\\\n#two", "a", r"one\"),
        ("a one\\", "a", "one"),
        (r"a \n\ x\ ", "a", "\n x"),
        ("! no\r  # no\n\na", "a", ""),
        ("a 1\na 2", "a", "2"),
    ] {
        assert_eq!(Properties::parse(text).unwrap().text(key), Some(value), "{text:?}");
    }
    assert!(["a \\u12", "a \\u+123"].iter().all(|text| Properties::parse(text).is_err()));
}

#[test]
fn reads_values_like_spark() {
    let settings = Properties::parse("a TRUE\nb = -3\nc maybe\n").unwrap();
    assert!(settings.flag("a", false).unwrap() && settings.flag("none", true).unwrap());
    assert_eq!((settings.number("b", 1).unwrap(), settings.number("none", 1).unwrap()), (-3, 1));
    let error = settings.flag("c", true).unwrap_err().to_string();
    assert_eq!(error, "c is \"maybe\"");
    assert!(settings.number("c", 1).is_err());
}

/// As Spark's `ConfigReader`.
#[test]
fn a_value_can_have_other_values_in_it() {
    let settings = "spark.dir s3a://${env:CARGO_PKG_NAME}/${spark.end}/${system:spark.end}\n\
        spark.end ${spark.last}\nspark.last x\nother y\n\
        spark.none ${spark.no} ${env:SHS_NONE} ${a b} ${other} ${} $${spark.last} ${\n\
        spark.round a${spark.round}\n\
        spark.hadoop.a ${spark.last}\n";
    let settings = Properties::parse(settings).unwrap();
    assert_eq!(settings.text("spark.dir"), Some("s3a://shs-replay/x/x"));
    let none = "${spark.no} ${env:SHS_NONE} ${a b} ${other} ${} $x ${";
    assert_eq!(settings.text("spark.none"), Some(none));
    // Spark doesn't start with this one.
    assert_eq!(settings.text("spark.round"), Some("aa${spark.round}"));
    // Hadoop looks among its own settings.
    assert_eq!(settings.under("spark.hadoop.")["a"], "${spark.last}");
}

#[test]
fn a_size_can_have_a_unit() {
    let settings = "a 10\nb 3K\nc 256m\nd 1gib\ne -1\nf -2kb\ng 1.5m\nh 5 m\ni 1x\nj +5\nk\nl 1ti\n\
        m 1p\nn 9b\no 99999999999999999999\n";
    let settings = Properties::parse(settings).unwrap();
    let size = |name| settings.bytes(name, 7).ok();
    let sizes = ["a", "b", "c", "d", "e", "f", "l", "m", "n", "none"].map(size);
    let expected = [10, 3 << 10, 256 << 20, 1 << 30, -1, -2048, 1 << 40, 1 << 50, 9, 7];
    assert_eq!(sizes, expected.map(Some));
    assert_eq!(["g", "h", "i", "j", "k", "o"].map(size), [None; 6]);
}

#[test]
fn a_time_can_have_a_unit() {
    let settings = "a 10s\nb 3\nc 250MS\nd 2min\ne 1h\nf 5 s\ng -1\nh 1w\ni 1d\nk +5s\nj 9000us\n";
    let settings = Properties::parse(settings).unwrap();
    let time = |name| settings.time(name, Duration::from_secs(7)).ok().map(|time| time.as_millis());
    let times = ["a", "b", "c", "d", "e", "i", "j", "none"].map(time);
    assert_eq!(times, [10_000, 3000, 250, 120_000, 3_600_000, 86_400_000, 9, 7000].map(Some));
    assert_eq!(["f", "g", "h", "k"].map(time), [None; 4]);
}
