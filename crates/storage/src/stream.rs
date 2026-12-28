//! Reads a file from its start, some way ahead of who uses it.
use crate::{answer, runtime};
use bytes::{Buf, Bytes};
use futures_util::{Stream, StreamExt};
use std::io::{Error, Read, Result};
use tokio::sync::mpsc::{Receiver, channel};

struct Pieces {
    /// `None` is the end. Without it, the task that reads has failed.
    pieces: Receiver<Result<Option<Bytes>>>,
    piece: Bytes,
    ended: bool,
}

/// Up to `ahead` pieces wait.
pub fn read(
    mut stream: impl Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    ahead: usize,
) -> Box<dyn Read + Send> {
    let (send, pieces) = channel(ahead);
    runtime().spawn(async move {
        loop {
            let piece = answer(async { stream.next().await.transpose() }).await;
            let last = !matches!(piece, Ok(Some(_)));
            // Nobody is there when the reader has seen enough.
            if send.send(piece).await.is_err() || last {
                return;
            }
        }
    });
    Box::new(Pieces { pieces, piece: Bytes::new(), ended: false })
}

impl Read for Pieces {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        while self.piece.is_empty() && !self.ended {
            let piece = self.pieces.blocking_recv();
            match piece.ok_or_else(|| Error::other("the file was not read to its end"))?? {
                Some(piece) => self.piece = piece,
                None => self.ended = true,
            }
        }
        let len = buffer.len().min(self.piece.len());
        self.piece.copy_to_slice(&mut buffer[..len]);
        Ok(len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream::iter;

    #[test]
    fn a_reading_task_that_panics_is_not_the_end_of_the_file() {
        let read = |last: fn() -> Bytes| {
            let pieces = iter([0, 1]).map(move |at| Ok(if at == 0 { "ab".into() } else { last() }));
            let (mut input, mut text) = (read(pieces, 1), String::new());
            let result = input.read_to_string(&mut text);
            (text, result.is_ok(), input.read(&mut [0; 9]).is_ok())
        };
        assert_eq!(read(|| "c".into()), ("abc".to_owned(), true, true));
        assert_eq!(read(|| panic!("a bug")), ("ab".to_owned(), false, false));
    }
}
