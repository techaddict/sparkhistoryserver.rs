//! Reads a file from its start, some way ahead of who uses it.
use crate::runtime;
use bytes::{Buf, Bytes};
use futures_util::{Stream, StreamExt};
use std::io::{Read, Result};
use tokio::sync::mpsc::{Receiver, channel};

struct Pieces {
    pieces: Receiver<Result<Bytes>>,
    piece: Bytes,
}

/// Up to `ahead` pieces wait.
pub fn read(
    mut stream: impl Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    ahead: usize,
) -> Box<dyn Read + Send> {
    let (send, pieces) = channel(ahead);
    runtime().spawn(async move {
        while let Some(piece) = stream.next().await {
            let failed = piece.is_err();
            // Nobody is there when the reader has seen enough.
            if send.send(piece).await.is_err() || failed {
                return;
            }
        }
    });
    Box::new(Pieces { pieces, piece: Bytes::new() })
}

impl Read for Pieces {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        while self.piece.is_empty() {
            match self.pieces.blocking_recv() {
                Some(piece) => self.piece = piece?,
                None => return Ok(0),
            }
        }
        let len = buffer.len().min(self.piece.len());
        self.piece.copy_to_slice(&mut buffer[..len]);
        Ok(len)
    }
}
