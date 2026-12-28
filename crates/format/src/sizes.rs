//! How much memory a message takes, found before it is decoded. An empty entry of a list has two bytes
//! in a file and can have hundreds in memory, so a small file could take all there is.
use crate::proto::*;
use anyhow::{Context, Result, bail, ensure};
use prost::Message;

/// As in `prost`, which decodes no deeper messages.
const DEEPEST: u32 = 100;

/// A message in `MESSAGES`.
pub trait Known: Message + Default {
    const AT: usize;
}

struct Field {
    number: u64,
    /// Of an entry in a list or a map, or of the only one.
    size: usize,
    repeated: bool,
    map: bool,
    /// Whether it is a list of numbers, which can be written as one field.
    packs: bool,
    /// Its message in `MESSAGES`.
    nested: Option<usize>,
}

include!(concat!(env!("OUT_DIR"), "/sizes.rs"));

/// Decodes a message if its lists and maps take about `left` bytes at most, and subtracts them. The
/// texts in them don't count, as the message has all their bytes.
pub fn decode<M: Known>(bytes: &[u8], left: &mut u64) -> Result<M> {
    let size = size(bytes, M::AT, DEEPEST)?;
    ensure!(size <= *left, "its lists would take over {} MB", *left >> 20);
    *left -= size;
    Ok(M::decode(bytes)?)
}

fn size(mut bytes: &[u8], message: usize, deeper: u32) -> Result<u64> {
    let deeper = deeper.checked_sub(1).context("a message is too deep")?;
    let (mut total, mut seen) = (0, 0_u64);
    while !bytes.is_empty() {
        let key = number(&mut bytes)?;
        let part = match key & 7 {
            0 => number(&mut bytes).map(|_| &[][..])?,
            1 => part(&mut bytes, 8)?,
            2 => {
                let len = number(&mut bytes)?;
                part(&mut bytes, len)?
            }
            5 => part(&mut bytes, 4)?,
            _ => bail!("a message is damaged"),
        };
        let Some(field) = MESSAGES[message].iter().find(|field| field.number == key >> 3) else {
            continue;
        };
        if field.repeated {
            let bit = 1 << (field.number % 64);
            // Lists and maps have room for some more when they get their first entry.
            let entries = match (seen & bit, field.map) {
                (0, true) => 11,
                (0, false) => 4,
                _ => 1,
            };
            let entries = match field.packs {
                // The last byte of a number is below 0x80.
                true => entries.max(part.iter().filter(|byte| **byte < 0x80).count() as u64),
                false => entries,
            };
            total += entries * field.size as u64;
            seen |= bit;
        }
        if let Some(nested) = field.nested {
            total += size(part, nested, deeper)?;
        }
    }
    Ok(total)
}

fn number(bytes: &mut &[u8]) -> Result<u64> {
    Ok(prost::encoding::decode_varint(bytes)?)
}

fn part<'a>(bytes: &mut &'a [u8], len: u64) -> Result<&'a [u8]> {
    let (part, rest) = bytes.split_at_checked(len as usize).context("a message is cut off")?;
    *bytes = rest;
    Ok(part)
}
