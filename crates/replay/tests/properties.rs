use shs_replay::properties::Properties;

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
