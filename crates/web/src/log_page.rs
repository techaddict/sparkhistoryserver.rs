//! The server's own log, after Spark's `LogPage` and `deploy.Utils`.
use crate::layout::{Needs, module, server_page};
use crate::request::{Request, Result, number};
use crate::text::{encode_url, text};
use anyhow::{Context, anyhow};
use flate2::bufread::GzDecoder;
use maud::{Markup, PreEscaped, html};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

const DEFAULT_BYTES: i32 = 100 * 1024;
/// The most that one page has, with buttons for the rest. It is made in memory, and takes several
/// times the size of the text.
const MOST_OF_PAGE: i32 = 1 << 20;
/// The most that the page's script gets at once. "Load New" asks for everything new in one piece, so
/// what is above this would be missing on the page.
const MOST: i32 = 16 << 20;

/// A part of the log.
struct Part {
    text: String,
    start: u64,
    end: u64,
    /// The size of the whole log.
    all: u64,
}

pub fn show(request: &Request) -> Result<Markup> {
    let (offset, length) = wanted(request)?;
    let Part { text: log, start, end, all } = read(request, offset, length.min(MOST_OF_PAGE));
    let size = end - start;
    let kind = request.param("logType").unwrap_or("null");
    let encoded = encode_url(kind);
    let load = format!(
        "window.onload = initLogPage('?self&logType={encoded}', {size}, {start}, {end}, {all}, {length});"
    );
    let button = |class, label| {
        html! { button type="button" class={ (class) " btn btn-secondary" } { (label) } }
    };
    let content = html! {
        (module(request.root, "utils.js"))
        div {
            p { a href={ (request.root) "/" } { "Back to Main page" } }
            span #log-data { "Showing " (size) " Bytes: " (start) " - " (end) " of " (all) }
            ."log-content overflow-auto p-1" style="height:80vh;" {
                div { (button("log-more-btn", "Load More")) }
                pre { (text(&log)) }
                ."no-new-alert alert alert-info d-none" { "End of Log" }
                div { (button("log-new-btn", "Load New")) }
            }
            script nonce=(request.nonce) { (PreEscaped(load)) }
        }
    };
    let title =
        format!("{} log page for history server", request.param("logType").unwrap_or("null"));
    Ok(server_page(request, &title, Needs::default(), content))
}

/// The text that the page's script loads.
pub fn plain(request: &Request) -> Result<String> {
    let (offset, length) = wanted(request)?;
    let Part { mut text, start, end, all } = read(request, offset, length);
    let dir = request.site.settings.log_dir.as_deref().unwrap_or_default();
    let kind = request.param("logType").unwrap_or("null");
    // Not a second text, as it can be large.
    text.insert_str(0, &format!("==== Bytes {start}-{end} of {all} of {dir}{kind} ====\n"));
    Ok(text)
}

/// The offset and the length. The page's script gets this length, as it would leave out text if
/// it asked for more than it gets.
fn wanted(request: &Request) -> Result<(Option<i64>, i32)> {
    let offset = request.param("offset").map(number).transpose()?;
    Ok((offset, request.number("byteLength", DEFAULT_BYTES)?.min(MOST)))
}

fn read(request: &Request, offset: Option<i64>, length: i32) -> Part {
    let nothing = |text: String| Part { text, start: 0, end: 0, all: 0 };
    let kind = match request.param("logType") {
        Some(kind @ ("stderr" | "stdout" | "out")) => kind,
        _ => {
            let text = "Error: Log type must be one of stderr, stdout, out";
            return nothing(text.into());
        }
    };
    let part = match &request.site.settings.log_dir {
        Some(dir) => {
            files(Path::new(dir), kind).and_then(|files| read_files(&files, offset, length))
        }
        // Not every server is started by a script that keeps its output. Spark looks in `logs` then,
        // but nothing of ours writes there, and it can be the folder of event logs.
        None => kept(offset, length),
    };
    part.unwrap_or_else(|error| nothing(format!("Error getting logs due to exception: {error:#}")))
}

/// The start and the end of what was asked for, without an offset at the end of the log.
fn range(all: u64, offset: Option<i64>, length: i32) -> anyhow::Result<(u64, u64)> {
    let length = u64::try_from(length).map_err(|_| anyhow!("{length}"))?;
    let start = match offset {
        Some(offset) => (offset.max(0) as u64).min(all),
        None => all.saturating_sub(length),
    };
    Ok((start, (start + length).min(all)))
}

fn kept(offset: Option<i64>, length: i32) -> anyhow::Result<Part> {
    let (log, dropped) = shs_api::messages::all();
    let all = dropped + log.len() as u64;
    let (start, end) = range(all, offset, length)?;
    let (start, end) = (start.max(dropped), end.max(dropped));
    let bytes = &log.as_bytes()[(start - dropped) as usize..(end - dropped) as usize];
    Ok(Part { text: String::from_utf8_lossy(bytes).into(), start, end, all })
}

/// The files of the log, with older ones first. Spark can close a file, name it after its time, and
/// pack it. Names come only from the folder itself, never from the request.
fn files(dir: &Path, kind: &str) -> anyhow::Result<Vec<PathBuf>> {
    let mut names = Vec::new();
    for file in std::fs::read_dir(dir).with_context(|| format!("open {}", dir.display()))? {
        let file = file?;
        // Follows links, as Spark does. Reading a pipe would never end.
        if std::fs::metadata(file.path()).is_ok_and(|file| file.is_file()) {
            names.push(file.file_name().to_string_lossy().into_owned());
        }
    }
    let active = match kind {
        "out" => names.iter().find(|name| name.ends_with(".out")).cloned(),
        _ => None,
    };
    let active = active.unwrap_or_else(|| kind.to_owned());
    names.retain(|name| name.starts_with(&active));
    names.sort_by_cached_key(|name| {
        let plain = name.strip_suffix(".gz").unwrap_or(name).to_owned();
        (*name == active, plain, name.clone())
    });
    Ok(names.iter().map(|name| dir.join(name)).collect())
}

fn read_files(files: &[PathBuf], offset: Option<i64>, length: i32) -> anyhow::Result<Part> {
    let sizes: Vec<u64> = files.iter().map(|file| size(file)).collect::<anyhow::Result<_>>()?;
    let (start, end) = range(sizes.iter().sum(), offset, length)?;
    // With room for the line that comes before the text.
    let (mut bytes, mut before) = (Vec::with_capacity((end - start) as usize + 1024), 0);
    for (file, size) in files.iter().zip(&sizes) {
        let (from, to) =
            (start.max(before) - before, end.min(before + size).saturating_sub(before));
        if from < to {
            let read =
                open_at(file, from).and_then(|input| input.take(to - from).read_to_end(&mut bytes));
            read.with_context(|| format!("read {}", file.display()))?;
        }
        before += size;
    }
    let text = String::from_utf8(bytes)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
    Ok(Part { text, start, end, all: before })
}

fn is_packed(file: &Path) -> bool {
    file.extension().is_some_and(|end| end == "gz")
}

/// The text of a packed file. Like Java, this reads every part that `gzip` appended, and ignores what
/// else follows, such as zeros.
struct Unpacked(Option<GzDecoder<BufReader<File>>>);

impl Unpacked {
    fn new(file: File) -> Self {
        Self(Some(GzDecoder::new(BufReader::new(file))))
    }
}

impl Read for Unpacked {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        while !buffer.is_empty()
            && let Some(part) = &mut self.0
        {
            let count = part.read(buffer)?;
            if count > 0 {
                return Ok(count);
            }
            let rest = self.0.take().map(GzDecoder::into_inner);
            self.0 = rest.map(GzDecoder::new).filter(|part| part.header().is_some());
        }
        Ok(0)
    }
}

/// The size of a packed file and when it changed, in seconds and nanoseconds. Another file with its
/// name can have the same size.
type State = (u64, i64, i64);
/// The sizes of the texts of packed files. Empty while the file is read.
type Known = BTreeMap<PathBuf, (State, Arc<Mutex<Option<u64>>>)>;

/// Where the size of this file's text is or comes.
fn known_size(known: &mut Known, file: &Path, state: State) -> Arc<Mutex<Option<u64>>> {
    if let Some((of, size)) = known.get(file)
        && *of == state
    {
        return size.clone();
    }
    // Names have the time, so there are always new ones.
    known.retain(|file, _| file.exists());
    let size = Arc::default();
    known.insert(file.to_owned(), (state, Arc::clone(&size)));
    size
}

/// The size of the text. For a packed file it is only known after reading it, which is done once, also
/// when several ask at the same time.
fn size(file: &Path) -> anyhow::Result<u64> {
    static KNOWN: Mutex<Known> = Mutex::new(BTreeMap::new());
    let context = || format!("read {}", file.display());
    let now = std::fs::metadata(file).with_context(context)?;
    if !is_packed(file) {
        return Ok(now.len());
    }
    let state = (now.len(), now.ctime(), now.ctime_nsec());
    let known = known_size(&mut KNOWN.lock().unwrap_or_else(PoisonError::into_inner), file, state);
    let mut known = known.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(size) = *known {
        return Ok(size);
    }
    let mut input = Unpacked::new(File::open(file).with_context(context)?);
    let size = std::io::copy(&mut input, &mut std::io::sink()).with_context(context)?;
    *known = Some(size);
    Ok(size)
}

/// Opens a file at this place of its text.
fn open_at(file: &Path, start: u64) -> std::io::Result<Box<dyn Read>> {
    let mut input = File::open(file)?;
    if !is_packed(file) {
        input.seek(SeekFrom::Start(start))?;
        return Ok(Box::new(input));
    }
    let mut input = Unpacked::new(input);
    std::io::copy(&mut (&mut input).take(start), &mut std::io::sink())?;
    Ok(Box::new(input))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_of_files_that_are_gone_are_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let mut known = Known::new();
        let file = |number| dir.path().join(format!("stdout-{number}.gz"));
        for number in 0..20 {
            std::fs::write(file(number), "").unwrap();
            let size = known_size(&mut known, &file(number), (1, 1, 1));
            assert!(Arc::ptr_eq(&size, &known_size(&mut known, &file(number), (1, 1, 1))));
            assert!(!Arc::ptr_eq(&size, &known_size(&mut known, &file(number), (1, 1, 2))));
            if number > 1 {
                std::fs::remove_file(file(number)).unwrap();
            }
        }
        assert_eq!(known.len(), 3);
    }
}
