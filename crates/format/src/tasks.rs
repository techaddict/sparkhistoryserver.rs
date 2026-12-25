//! One stage's tasks, stored by column so a page decodes only the columns it needs.
use crate::proto::{ColumnMeta, Dictionary, TaskHeader};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::HashMap;

const ZSTD_LEVEL: i32 = 3;

#[derive(Clone, Debug, PartialEq)]
pub enum Column {
    Int(Vec<i64>),
    Str { dict: Vec<String>, codes: Vec<i64> },
}

/// Builds a string column, keeping each distinct value once.
#[derive(Default)]
pub struct StrBuilder {
    dict: Vec<String>,
    codes: Vec<i64>,
    seen: HashMap<String, i64>,
}

impl StrBuilder {
    pub fn push(&mut self, value: &str) {
        let code = match self.seen.get(value) {
            Some(code) => *code,
            None => {
                let code = self.dict.len() as i64;
                self.dict.push(value.to_owned());
                self.seen.insert(value.to_owned(), code);
                code
            }
        };
        self.codes.push(code);
    }

    pub fn finish(self) -> Column {
        Column::Str { dict: self.dict, codes: self.codes }
    }
}

/// Layout: header length (u32), header, then the compressed columns.
pub fn encode(rows: usize, columns: &[(u32, Column)]) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut metas = Vec::with_capacity(columns.len());
    for (id, column) in columns {
        let (values, dict) = match column {
            Column::Int(values) => (values, None),
            Column::Str { dict, codes } => (codes, Some(dict)),
        };
        ensure!(values.len() == rows, "column {id} has {} rows, expected {rows}", values.len());
        let (base, width, raw) = pack(values);
        let packed = zstd::bulk::compress(&raw, ZSTD_LEVEL)?;
        let (offset, len) = (body.len() as u64, packed.len() as u64);
        body.extend_from_slice(&packed);
        let dict_offset = body.len() as u64;
        if let Some(values) = dict {
            let values = Dictionary { values: values.clone() }.encode_to_vec();
            body.extend_from_slice(&zstd::encode_all(&values[..], ZSTD_LEVEL)?);
        }
        metas.push(ColumnMeta {
            id: *id,
            base,
            width,
            offset,
            len,
            text: dict.is_some(),
            dict_offset,
            dict_len: body.len() as u64 - dict_offset,
        });
    }
    let header = TaskHeader { rows: rows as u32, columns: metas }.encode_to_vec();
    let mut out = Vec::with_capacity(4 + header.len() + body.len());
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&body);
    Ok(out)
}

/// Adds rows to a block and sorts them all by the numeric column `sort`. `mark` is a column and
/// the value it gets in all old rows.
pub fn merge(
    old: &TaskBlock,
    new: Vec<(u32, Column)>,
    sort: u32,
    mark: Option<(u32, i64)>,
) -> Result<Vec<u8>> {
    let missing = old.column_ids().find(|id| new.iter().all(|(new, _)| new != id));
    ensure!(missing.is_none(), "task column {missing:?} is missing");
    let mut columns = Vec::with_capacity(new.len());
    for (id, new) in new {
        let column = match (old.column(id)?, new) {
            (Column::Int(mut values), Column::Int(more)) => {
                if let Some((_, value)) = mark.filter(|(column, _)| *column == id) {
                    values.fill(value);
                }
                values.extend(more);
                Column::Int(values)
            }
            (Column::Str { mut dict, mut codes }, Column::Str { dict: more, codes: rows }) => {
                let first = dict.len() as i64;
                dict.extend(more);
                codes.extend(rows.into_iter().map(|code| first + code));
                Column::Str { dict, codes }
            }
            _ => bail!("task column {id} changed its type"),
        };
        columns.push((id, column));
    }
    let keys = columns.iter().find_map(|(id, column)| match column {
        Column::Int(keys) if *id == sort => Some(keys),
        _ => None,
    });
    let keys = keys.with_context(|| format!("no numeric task column {sort}"))?;
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|&row| keys[row]);
    for (id, column) in &mut columns {
        let (Column::Int(values) | Column::Str { codes: values, .. }) = column;
        ensure!(values.len() == order.len(), "column {id} has {} rows", values.len());
        *values = order.iter().map(|&row| values[row]).collect();
    }
    encode(order.len(), &columns)
}

pub struct TaskBlock {
    bytes: Vec<u8>,
    body: usize,
    header: TaskHeader,
}

impl TaskBlock {
    pub fn parse(bytes: Vec<u8>) -> Result<Self> {
        let len = bytes.first_chunk::<4>().context("task block is too short")?;
        let body = 4 + u32::from_le_bytes(*len) as usize;
        let header = TaskHeader::decode(bytes.get(4..body).context("task header is cut off")?)?;
        Ok(Self { bytes, body, header })
    }

    pub fn rows(&self) -> usize {
        self.header.rows as usize
    }

    pub fn column(&self, id: u32) -> Result<Column> {
        let meta = self.header.columns.iter().find(|c| c.id == id);
        let meta = meta.with_context(|| format!("no task column {id}"))?;
        let packed = self.part(meta.offset, meta.len)?;
        ensure!(meta.width <= 8, "column {id} has the wrong width");
        let raw = zstd::bulk::decompress(packed, self.rows() * meta.width as usize)?;
        let values = unpack(meta.base, meta.width, &raw, self.rows())?;
        if !meta.text {
            return Ok(Column::Int(values));
        }
        let dict = zstd::decode_all(self.part(meta.dict_offset, meta.dict_len)?)?;
        Ok(Column::Str { dict: Dictionary::decode(&dict[..])?.values, codes: values })
    }

    fn part(&self, offset: u64, len: u64) -> Result<&[u8]> {
        let body = &self.bytes[self.body..];
        let end = offset.checked_add(len).context("column is cut off")?;
        body.get(offset as usize..end as usize).context("column is cut off")
    }

    pub fn ints(&self, id: u32) -> Result<Vec<i64>> {
        match self.column(id)? {
            Column::Int(values) => Ok(values),
            Column::Str { .. } => bail!("task column {id} is text"),
        }
    }

    pub fn column_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.header.columns.iter().map(|column| column.id)
    }

    /// Row numbers for one page, sorted by a numeric column. Ties follow `tie`, the task ID.
    pub fn page(
        &self,
        sort: u32,
        tie: u32,
        desc: bool,
        offset: usize,
        len: usize,
    ) -> Result<Vec<usize>> {
        let (keys, ties) = (self.ints(sort)?, self.ints(tie)?);
        let mut order: Vec<usize> = (0..self.rows()).collect();
        order.sort_unstable_by_key(|&row| (keys[row], ties[row]));
        if desc {
            order.reverse();
        }
        Ok(order.into_iter().skip(offset).take(len).collect())
    }
}

fn pack(values: &[i64]) -> (i64, u32, Vec<u8>) {
    let base = values.iter().copied().min().unwrap_or(0);
    let range = values.iter().copied().max().unwrap_or(0).wrapping_sub(base) as u64;
    let width = match range {
        0 => 0,
        1..=0xff => 1,
        0x100..=0xffff => 2,
        0x1_0000..=0xffff_ffff => 4,
        _ => 8,
    };
    let mut raw = Vec::with_capacity(values.len() * width);
    for value in values {
        raw.extend_from_slice(&(value.wrapping_sub(base) as u64).to_le_bytes()[..width]);
    }
    (base, width as u32, raw)
}

fn unpack(base: i64, width: u32, raw: &[u8], rows: usize) -> Result<Vec<i64>> {
    if width == 0 {
        return Ok(vec![base; rows]);
    }
    let width = width as usize;
    ensure!(raw.len() == rows * width, "column has the wrong size");
    Ok(raw
        .chunks_exact(width)
        .map(|chunk| {
            let mut value = [0; 8];
            value[..width].copy_from_slice(chunk);
            base.wrapping_add(u64::from_le_bytes(value) as i64)
        })
        .collect())
}
