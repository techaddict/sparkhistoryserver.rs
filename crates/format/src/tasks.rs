//! One stage's tasks, stored by column so a page decodes only the columns it needs.
use crate::columns::{DROPPED, TASK_ID};
use crate::container::{BlockKind, compress, decompress, task_part, unpack_foreign};
use crate::proto::{ColumnMeta, Dictionary, TaskHeader};
use crate::sizes::decode;
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::HashMap;

/// The most that a header may take in memory.
const MOST_HEADER: u64 = 16 << 20;
/// A column with the same value everywhere takes no space in a file, so a small one could have any
/// number of rows. But real tasks have different IDs, which take more than one byte in four rows.
const FEW_ROWS: usize = 1_000_000;
const ROWS_PER_BYTE: usize = 4;

#[derive(Clone, Debug, PartialEq)]
pub enum Column {
    Int(Vec<i64>),
    Str { dict: Vec<String>, codes: Vec<i64> },
}

impl Column {
    fn values(&mut self) -> &mut Vec<i64> {
        let (Self::Int(values) | Self::Str { codes: values, .. }) = self;
        values
    }

    fn len(&self) -> usize {
        let (Self::Int(values) | Self::Str { codes: values, .. }) = self;
        values.len()
    }

    /// Adds the rows of another column of the same type.
    fn append(&mut self, more: Self) -> Result<()> {
        match (self, more) {
            (Self::Int(values), Self::Int(more)) => values.extend(more),
            (Self::Str { dict, codes }, Self::Str { dict: more, codes: rows }) => {
                let first = dict.len() as i64;
                dict.extend(more);
                codes.extend(rows.into_iter().map(|code| first + code));
            }
            _ => bail!("a task column changed its type"),
        }
        Ok(())
    }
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
    encode_last(rows, columns, 0, 0)
}

/// The block of a stage that has `part_rows` more tasks in `parts` other blocks. The other blocks
/// lack the column `DROPPED`, and in this one it starts with their tasks.
pub fn encode_last(
    rows: usize,
    columns: &[(u32, Column)],
    parts: u32,
    part_rows: usize,
) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut metas = Vec::with_capacity(columns.len());
    for (id, column) in columns {
        let (values, dict) = match column {
            Column::Int(values) => (values, None),
            Column::Str { dict, codes } => (codes, Some(dict)),
        };
        let rows = if *id == DROPPED { part_rows + rows } else { rows };
        ensure!(values.len() == rows, "column {id} has {} rows, expected {rows}", values.len());
        let (base, width, raw) = pack(values);
        let packed = compress(&raw)?;
        let (offset, len) = (body.len() as u64, packed.len() as u64);
        body.extend_from_slice(&packed);
        let dict_offset = body.len() as u64;
        if let Some(values) = dict {
            let values = Dictionary { values: values.clone() }.encode_to_vec();
            body.extend_from_slice(&compress(&values)?);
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
    let header =
        TaskHeader { rows: rows as u32, columns: metas, parts, part_rows: part_rows as u32 };
    let header = header.encode_to_vec();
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
        let mut column = old.own_column(id)?;
        if let Some((_, value)) = mark.filter(|(column, _)| *column == id) {
            column.values().fill(value);
        }
        column.append(new).with_context(|| format!("task column {id}"))?;
        columns.push((id, column));
    }
    // With tasks in other blocks, only a reader can sort all.
    if old.header.parts > 0 {
        let rows = columns.iter().find(|(id, _)| *id == sort).map(|(_, column)| column.len());
        let (parts, part_rows) = (old.header.parts, old.header.part_rows as usize);
        return encode_last(rows.unwrap_or_default(), &columns, parts, part_rows);
    }
    let keys = columns.iter().find_map(|(id, column)| match column {
        Column::Int(keys) if *id == sort => Some(keys),
        _ => None,
    });
    let keys = keys.with_context(|| format!("no numeric task column {sort}"))?;
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|&row| keys[row]);
    for (id, column) in &mut columns {
        let values = column.values();
        ensure!(values.len() == order.len(), "column {id} has {} rows", values.len());
        *values = order.iter().map(|&row| values[row]).collect();
    }
    encode(order.len(), &columns)
}

pub struct TaskBlock {
    bytes: Vec<u8>,
    body: usize,
    header: TaskHeader,
    /// The other blocks of a large stage, and the order of all rows by task ID.
    parts: Vec<TaskBlock>,
    order: Vec<usize>,
}

impl TaskBlock {
    pub fn parse(bytes: Vec<u8>) -> Result<Self> {
        let len = bytes.first_chunk::<4>().context("task block is too short")?;
        let body = 4 + u32::from_le_bytes(*len) as usize;
        let header = bytes.get(4..body).context("task header is cut off")?;
        let header: TaskHeader = decode(header, &mut { MOST_HEADER }).context("task header")?;
        check_rows(header.rows as usize, bytes.len())?;
        Ok(Self { bytes, body, header, parts: Vec::new(), order: Vec::new() })
    }

    /// Reads the tasks of a stage. `read` finds a block.
    pub fn read(
        mut read: impl FnMut(BlockKind, u64, u64) -> Result<Option<Vec<u8>>>,
        stage: u64,
        attempt: u64,
    ) -> Result<Option<Self>> {
        let Some(bytes) = read(BlockKind::Tasks, stage, attempt)? else { return Ok(None) };
        let mut block = Self::parse(bytes)?;
        for part in 0..block.header.parts {
            let bytes = read(BlockKind::TaskPart, stage, task_part(attempt, part))?;
            block.parts.push(Self::parse(bytes.context("a part of the tasks is missing")?)?);
        }
        if !block.parts.is_empty() {
            let rows: usize = block.parts.iter().map(|part| part.header.rows as usize).sum();
            ensure!(rows == block.header.part_rows as usize, "the parts have {rows} tasks");
            let all = block.parts.iter().map(|part| part.bytes.len()).sum::<usize>();
            check_rows(rows, all)?;
            let ids = block.ints(TASK_ID)?;
            let mut order: Vec<usize> = (0..ids.len()).collect();
            order.sort_by_key(|&row| ids[row]);
            block.order = order;
        }
        Ok(Some(block))
    }

    pub fn rows(&self) -> usize {
        self.header.part_rows as usize + self.header.rows as usize
    }

    pub fn column(&self, id: u32) -> Result<Column> {
        let own = self.own_column(id)?;
        let mut blocks = self.parts.iter().filter(|_| id != DROPPED);
        let Some(first) = blocks.next() else { return Ok(self.in_order(own)) };
        let mut column = first.own_column(id)?;
        blocks.try_for_each(|block| column.append(block.own_column(id)?))?;
        column.append(own)?;
        Ok(self.in_order(column))
    }

    fn in_order(&self, mut column: Column) -> Column {
        if !self.order.is_empty() {
            let values = column.values();
            *values = self.order.iter().map(|&row| values[row]).collect();
        }
        column
    }

    /// Without the tasks of other blocks.
    fn own_column(&self, id: u32) -> Result<Column> {
        let rows = if id == DROPPED { self.rows() } else { self.header.rows as usize };
        let meta = self.header.columns.iter().find(|c| c.id == id);
        let meta = meta.with_context(|| format!("no task column {id}"))?;
        let packed = self.part(meta.offset, meta.len)?;
        ensure!(meta.width <= 8, "column {id} has the wrong width");
        let raw = decompress(packed, rows * meta.width as usize)?;
        let values = unpack(meta.base, meta.width, &raw, rows)?;
        if !meta.text {
            return Ok(Column::Int(values));
        }
        let dict: Dictionary = unpack_foreign(self.part(meta.dict_offset, meta.dict_len)?)
            .with_context(|| format!("the texts of task column {id}"))?;
        Ok(Column::Str { dict: dict.values, codes: values })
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

fn check_rows(rows: usize, bytes: usize) -> Result<()> {
    let most = FEW_ROWS.max(bytes.saturating_mul(ROWS_PER_BYTE));
    ensure!(rows <= most, "{rows} tasks don't fit into {bytes} bytes");
    Ok(())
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
