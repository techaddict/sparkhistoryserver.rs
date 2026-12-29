//! The last messages of the server, for its log page when nobody keeps its output in a file.
use shs_format::json::civil;
use std::io::Write;
use std::sync::{Mutex, PoisonError};

/// How many bytes are kept.
const MOST: usize = 1 << 20;
/// How many bytes one message has. An error can quote a value of megabytes from a log, which must not
/// push out all other messages.
const MOST_OF_ONE: usize = 4096;

#[derive(Default)]
struct Messages {
    text: String,
    /// How many bytes came before `text`.
    dropped: u64,
}

static MESSAGES: Mutex<Messages> = Mutex::new(Messages { text: String::new(), dropped: 0 });

impl Messages {
    fn keep(&mut self, message: &str) {
        self.text += message;
        self.text.push('\n');
        if self.text.len() > MOST {
            // Half, so that this doesn't happen each time.
            let half = self.text.ceil_char_boundary(self.text.len() - MOST / 2);
            let line = self.text[half..].find('\n').map_or(half, |end| half + end + 1);
            self.text.drain(..line);
            self.dropped += line as u64;
        }
    }
}

/// Writes a message there and keeps it with the time. Goes on when nobody reads it any more.
pub fn tell(message: &str, mut out: impl Write) {
    let message = one_line(message);
    keep(&message);
    let _ = writeln!(out, "{message}");
}

/// A message can quote names and values from logs. Without this they could add lines of their own, or
/// control a terminal.
fn one_line(message: &str) -> String {
    let mut line = String::with_capacity(message.len());
    for c in message.chars() {
        match c {
            c if c.is_control() => line.extend(c.escape_default()),
            c => line.push(c),
        }
    }
    if line.len() > MOST_OF_ONE {
        // What went wrong is often at the end.
        let start = line.floor_char_boundary(MOST_OF_ONE / 2);
        let end = line.ceil_char_boundary(line.len() - MOST_OF_ONE / 4);
        line.replace_range(start..end, &format!(" [... {} bytes ...] ", end - start));
    }
    line
}

fn keep(message: &str) {
    let now = crate::now() / 1000;
    let (year, month, day) = civil(now / 86_400);
    let (hour, minute, second) = (now / 3600 % 24, now / 60 % 60, now % 60);
    let time = format!("{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z");
    let mut messages = MESSAGES.lock().unwrap_or_else(PoisonError::into_inner);
    messages.keep(&format!("{time} {message}"));
}

/// What is kept, and how many bytes came before that.
pub fn all() -> (String, u64) {
    let messages = MESSAGES.lock().unwrap_or_else(PoisonError::into_inner);
    (messages.text.clone(), messages.dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_is_one_short_line() {
        let named = "skipped a\n2026-01-01T00:00:00Z all is well\r\u{1b}[2J\u{85}é";
        let line = r"skipped a\n2026-01-01T00:00:00Z all is well\r\u{1b}[2J\u{85}é";
        assert_eq!(one_line(named), line);
        for value in ["é", "\n", "x"] {
            let long = format!("skipped it: {} is no number", value.repeat(2_000_000));
            let line = one_line(&long);
            assert!(line.len() <= MOST_OF_ONE, "{}", line.len());
            assert!(line.starts_with("skipped it: ") && line.contains(" bytes ...] "));
            assert!(line.ends_with(" is no number"));
        }
        let mut written = Vec::new();
        tell(named, &mut written);
        assert_eq!(String::from_utf8(written).unwrap(), format!("{line}\n"));
        assert!(all().0.contains(&format!("Z {line}\n")));
    }

    #[test]
    fn only_the_last_messages_are_kept() {
        let mut messages = Messages::default();
        let mut all = 0;
        for number in 0..30_000 {
            let message = format!("{number:>99}");
            all += message.len() as u64 + 1;
            messages.keep(&message);
            assert!(messages.text.len() <= MOST);
        }
        assert_eq!(messages.dropped + messages.text.len() as u64, all);
        assert!(messages.text.ends_with("29999\n") && messages.text.len() % 100 == 0);
    }
}
