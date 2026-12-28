//! Small messages of one kind, many to a block, as single blocks would take several times the space.
use anyhow::Result;
use prost::Message;
use shs_format::container::{BlockKind, Writer, pack, unpack};
use shs_format::proto::SharedBlock;

/// The size of a block before compression. Reading a message takes in all of its block.
const BLOCK_BYTES: usize = 1 << 20;

#[derive(Clone)]
pub struct Shared {
    kind: BlockKind,
    /// Those not in the file yet.
    waiting: SharedBlock,
    waiting_bytes: usize,
}

impl Shared {
    pub fn new(kind: BlockKind) -> Self {
        Self { kind, waiting: SharedBlock::default(), waiting_bytes: 0 }
    }

    /// Adds a message, or puts it in place of the one with the same ID.
    pub fn add(&mut self, id: i64, message: Vec<u8>, writer: &mut Writer) -> Result<()> {
        self.waiting_bytes += message.len();
        if let Some(old) = self.waiting.messages.insert(id, message) {
            self.waiting_bytes -= old.len();
        }
        if self.waiting_bytes >= BLOCK_BYTES {
            self.write(writer)?;
        }
        Ok(())
    }

    /// Reads back a message.
    pub fn read<M: Message + Default>(&self, id: i64, writer: &mut Writer) -> Result<Option<M>> {
        if let Some(message) = self.waiting.messages.get(&id) {
            return Ok(Some(M::decode(&message[..])?));
        }
        let Some(block) = writer.read(self.kind, id as u64, 0)? else { return Ok(None) };
        let block: SharedBlock = unpack(&block)?;
        Ok(block.messages.get(&id).map(|message| M::decode(&message[..])).transpose()?)
    }

    pub fn remove(&mut self, id: i64, writer: &mut Writer) {
        if let Some(old) = self.waiting.messages.remove(&id) {
            self.waiting_bytes -= old.len();
        }
        writer.forget(self.kind, id as u64, 0..=0);
    }

    /// Writes the messages that wait.
    pub fn write(&mut self, writer: &mut Writer) -> Result<()> {
        let block = std::mem::take(&mut self.waiting);
        self.waiting_bytes = 0;
        if block.messages.is_empty() {
            return Ok(());
        }
        let keys: Vec<_> = block.messages.keys().map(|&id| (id as u64, 0)).collect();
        writer.replace_all(self.kind, &keys, &pack(&block)?)
    }
}
