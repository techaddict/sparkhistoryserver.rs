//! The compressed streams Spark can write event logs in, apart from zstd. Each is a series of
//! blocks in the format of the Java library that Spark uses.
use std::io::{Error, ErrorKind, Read, Result};

/// Reads the next block and unpacks it into the empty `out`. Returns false at the end.
type NextBlock = fn(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool>;

pub struct Blocks<R> {
    input: R,
    next: NextBlock,
    packed: Vec<u8>,
    block: Vec<u8>,
    position: usize,
}

impl<R: Read> Blocks<R> {
    /// The reader for a codec by Spark's name for it.
    pub fn new(codec: &str, input: R) -> Option<Self> {
        let next = match codec {
            "lz4" => lz4,
            "lzf" => lzf,
            "snappy" => snappy,
            _ => return None,
        };
        Some(Self { input, next, packed: Vec::new(), block: Vec::new(), position: 0 })
    }
}

impl<R: Read> Read for Blocks<R> {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        while self.position == self.block.len() {
            self.block.clear();
            self.position = 0;
            if !(self.next)(&mut self.input, &mut self.packed, &mut self.block)? {
                return Ok(0);
            }
        }
        let read = (&self.block[self.position..]).read(buffer)?;
        self.position += read;
        Ok(read)
    }
}

/// The largest block that lz4-java writes.
const MAX_LZ4_BLOCK: usize = 1 << 25;
/// The largest block that snappy-java reads.
const MAX_SNAPPY_BLOCK: usize = 512 << 20;
/// Three packed bytes of snappy become 64 at most.
const MAX_SNAPPY_RATIO: usize = 22;

/// Reads until `buffer` is full or the input ends, and returns how much it read.
fn fill(input: &mut dyn Read, buffer: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        match input.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

/// Reads `len` bytes. The length can be wrong, so it does not reserve memory for more than a
/// block should have.
fn take(input: &mut dyn Read, len: usize, into: &mut Vec<u8>) -> Result<()> {
    into.clear();
    match input.take(len as u64).read_to_end(into)? == len {
        true => Ok(()),
        false => Err(ErrorKind::UnexpectedEof.into()),
    }
}

fn damaged(what: &str) -> Error {
    Error::new(ErrorKind::InvalidData, format!("damaged {what} block"))
}

/// `LZ4BlockOutputStream` of lz4-java. An empty block ends a stream, and another may follow. Like
/// lz4-java, this takes a part of a header for the end.
fn lz4(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool> {
    let mut header = [0; 21]; // magic, method, packed size, size, checksum
    if fill(input, &mut header)? < header.len() {
        return Ok(false);
    }
    let size = |at: usize| u32::from_le_bytes([0, 1, 2, 3].map(|i| header[at + i])) as usize;
    let (packed_len, len) = (size(9), size(13));
    if &header[..8] != b"LZ4Block" || packed_len.max(len) > MAX_LZ4_BLOCK {
        return Err(damaged("lz4"));
    }
    match header[8] & 0xf0 {
        0x10 => take(input, packed_len, out)?,
        0x20 => {
            take(input, packed_len, packed)?;
            out.resize(len, 0);
            let written = lz4_flex::block::decompress_into(packed, out);
            written.ok().filter(|written| *written == len).ok_or_else(|| damaged("lz4"))?;
        }
        _ => return Err(damaged("lz4")),
    }
    Ok(true)
}

/// `SnappyOutputStream` of snappy-java. A new stream starts with a header of 16 bytes.
/// Like snappy-java, this takes a part of a block's size for the end.
fn snappy(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool> {
    let mut word = [0; 4];
    if fill(input, &mut word)? < word.len() {
        return Ok(false);
    }
    if word == [0x82, b'S', b'N', b'A'] {
        input.read_exact(&mut [0; 12])?;
        return Ok(true);
    }
    let packed_len = u32::from_be_bytes(word) as usize;
    if packed_len > MAX_SNAPPY_BLOCK {
        return Err(damaged("snappy"));
    }
    take(input, packed_len, packed)?;
    let len = snap::raw::decompress_len(packed).map_err(|_| damaged("snappy"))?;
    if len > MAX_SNAPPY_BLOCK.min(packed_len * MAX_SNAPPY_RATIO) {
        return Err(damaged("snappy"));
    }
    *out = snap::raw::Decoder::new().decompress_vec(packed).map_err(|_| damaged("snappy"))?;
    Ok(true)
}

/// `LZFOutputStream` of compress-lzf.
fn lzf(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool> {
    let mut header = [0; 5]; // "ZV", type, size
    match fill(input, &mut header)? {
        0 => return Ok(false),
        5 => {}
        _ => return Err(ErrorKind::UnexpectedEof.into()),
    }
    let len = usize::from(u16::from_be_bytes([header[3], header[4]]));
    match &header[..3] {
        b"ZV\0" => take(input, len, out)?,
        b"ZV\x01" => {
            let mut size = [0; 2];
            input.read_exact(&mut size)?;
            take(input, len, packed)?;
            unpack_lzf(packed, out).ok_or_else(|| damaged("lzf"))?;
            if out.len() != usize::from(u16::from_be_bytes(size)) {
                return Err(damaged("lzf"));
            }
        }
        _ => return Err(damaged("lzf")),
    }
    Ok(true)
}

/// A control byte starts each piece: below 32 come new bytes, otherwise a copy of earlier ones.
fn unpack_lzf(packed: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let mut input = packed.iter().map(|&byte| usize::from(byte));
    while let Some(control) = input.next() {
        if control < 32 {
            for _ in 0..=control {
                out.push(input.next()? as u8);
            }
            continue;
        }
        let mut len = (control >> 5) + 2;
        if len == 9 {
            len += input.next()?;
        }
        let back = ((control & 31) << 8) + input.next()? + 1;
        let start = out.len().checked_sub(back)?;
        for at in start..start + len {
            out.push(out[at]); // the copy can overlap what it adds
        }
    }
    Some(())
}
