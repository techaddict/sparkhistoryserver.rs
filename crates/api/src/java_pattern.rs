//! Patterns written for `java.util.regex`, for a library that reads some of them differently.
use anyhow::Result;
use fancy_regex::{Regex, RegexBuilder};

/// Enough for a pattern that repeats a class thousands of times.
const MAX_SIZE: usize = 64 << 20;

const BLANK: &str = r" \t\x{A0}\x{1680}\x{180E}\x{2000}-\x{200A}\x{202F}\x{205F}\x{3000}";
const LINE: &str = r"\n\x0B\f\r\x{85}\x{2028}\x{2029}";
/// Before the last line end, or at the end.
const END: &str = r"(?=(?:\r\n|[\n\r\x{85}\x{2028}\x{2029}])?\z)";
/// The same with the flag `m`.
const LINE_END: &str = r"(?=[\n\r\x{85}\x{2028}\x{2029}]|\z)";

pub fn java_pattern(pattern: &str) -> Result<Regex> {
    let translated = translate(pattern);
    Ok(RegexBuilder::new(&translated).delegate_size_limit(MAX_SIZE).build()?)
}

fn translate(pattern: &str) -> String {
    let mut out = String::new();
    let mut rest = pattern;
    let by_line = pattern.split("(?").skip(1).any(|group| {
        group
            .trim_start_matches(|flag: char| flag.is_ascii_alphabetic() && flag != 'm')
            .starts_with('m')
    });
    // How many brackets are open.
    let mut classes = 0_i32;
    while let Some(next) = rest.chars().next() {
        let mut length = next.len_utf8();
        match next {
            '\\' => {
                let Some(escaped) = rest[1..].chars().next() else {
                    out.push('\\');
                    break;
                };
                length += escaped.len_utf8();
                match escaped {
                    'Q' => {
                        let quoted = rest[2..].split(r"\E").next().unwrap_or_default();
                        length = (2 + quoted.len() + 2).min(rest.len());
                        out.push_str(&fancy_regex::escape(quoted));
                    }
                    'h' => out.push_str(&format!("[{BLANK}]")),
                    'H' => out.push_str(&format!("[^{BLANK}]")),
                    'v' => out.push_str(&format!("[{LINE}]")),
                    'V' => out.push_str(&format!("[^{LINE}]")),
                    // Java means only ASCII with these.
                    'w' => out.push_str("[a-zA-Z0-9_]"),
                    'W' => out.push_str("[^a-zA-Z0-9_]"),
                    'd' => out.push_str("[0-9]"),
                    'D' => out.push_str("[^0-9]"),
                    's' => out.push_str(r"[ \t\n\x0B\f\r]"),
                    'S' => out.push_str(r"[^ \t\n\x0B\f\r]"),
                    'Z' => out.push_str(END),
                    _ => out.push_str(&rest[..length]),
                }
            }
            '[' => {
                classes += 1;
                // A closing bracket in the first place is a character.
                for first in ["[^]", "[]", "[^", "["] {
                    if rest.starts_with(first) {
                        length = first.len();
                        break;
                    }
                }
                out.push_str(&rest[..length].replace(']', r"\]"));
            }
            ']' => {
                classes = (classes - 1).max(0);
                out.push(']');
            }
            // In a class, two of these are an operator for the library.
            '-' | '~' if classes > 0 && rest[1..].starts_with(next) => {
                out.push('\\');
                out.push(next);
            }
            '$' if classes == 0 => out.push_str(if by_line { LINE_END } else { END }),
            _ => out.push(next),
        }
        rest = &rest[length..];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::java_pattern;

    #[test]
    fn finds_what_java_finds() {
        let cases = [
            (r"password\h*=", "password \u{a0}= x", true),
            (r"a\H", "a ", false),
            (r"ok$", "ok\n", true),
            (r"ok$", "ok\nno", false),
            (r"(?im)ok$", "OK\nno", true),
            (r"a[$]", "a$", true),
            (r"a\vb", "a\u{2028}b", true),
            (r"[a-z--b]", "A", true),
            (r"[]x]y", "]y", true),
            (r"[^]x]y", "]y", false),
            (r"\Qa.b\E+", "a.bb", true),
            (r"\Qa.b", "axb", false),
            (r"key\W", "keyé", true),
            (r"[\w.]{0,500}secret[\w.]{0,500}", "my.secret", true),
            (r"(?=.*secret)x", "x secret", true),
        ];
        for (pattern, text, expected) in cases {
            let found = java_pattern(pattern).unwrap().is_match(text).unwrap();
            assert_eq!(found, expected, "{pattern} in {text:?}");
        }
        assert!(java_pattern("a(").is_err());
        assert!(java_pattern("a\\").is_err());
    }
}
