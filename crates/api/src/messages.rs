//! The last messages of the server, for its log page when nobody keeps its output in a file.
use shs_format::json::civil;
use std::sync::{Mutex, PoisonError};

/// How many bytes are kept.
const MOST: usize = 1 << 20;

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

/// Keeps a message with the time.
pub fn keep(message: &str) {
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
