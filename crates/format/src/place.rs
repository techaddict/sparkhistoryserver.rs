//! Files and folders on a disk, or on storage that the crate `shs-storage` reaches.
use anyhow::{Context, Result};
use std::ffi::OsString;
use std::fmt;
use std::fs::{File, Metadata, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

/// What storage knows about a file or folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: OsString,
    pub folder: bool,
    pub size: u64,
    /// In milliseconds since 1970. 0 when the storage doesn't have it, as S3 for a folder.
    pub modified: i64,
}

/// A folder and what is in it. `None` when the caller of `Place::folders` knows that already.
pub type Listed = (Entry, Result<Option<Vec<Entry>>>);

/// Storage that is not a disk. A path starts with a slash and has no other at its end. When a file
/// that should be read is not there, the error is an `ErrorKind::NotFound`, as from a disk. When the
/// storage doesn't answer, it is an `ErrorKind::TimedOut`, and the same may go well later. When we lack
/// the rights, it is an `ErrorKind::PermissionDenied`.
pub trait Remote: Send + Sync {
    /// What all paths follow, such as `s3a://bucket`.
    fn url(&self) -> &str;
    fn entry(&self, path: &str) -> Result<Option<Entry>>;
    /// A folder that is not there may be an error or empty.
    fn list(&self, path: &str) -> Result<Vec<Entry>>;
    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>>;
    /// Reads a part of the file that `entry` is of. It may keep it for the next time.
    fn read(&self, path: &str, entry: &Entry, offset: u64, len: usize) -> Result<Vec<u8>>;
    /// Reads the first `most` bytes of a file, or all if it has fewer. It keeps nothing, because
    /// this is for many files that are each read once.
    fn start(&self, path: &str, most: usize) -> Result<Vec<u8>>;
    /// Reads the file from its start.
    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>>;
    /// Copies a file from the disk. Others see it when it is complete, or not at all.
    fn put(&self, path: &str, from: &Path) -> Result<()>;
    /// Deletes a file, or a folder that is empty.
    fn remove(&self, path: &str) -> Result<()>;
}

/// Whether the storage didn't answer.
pub fn is_away(error: &anyhow::Error) -> bool {
    kind(error) == Some(ErrorKind::TimedOut)
}

pub fn is_not_found(error: &anyhow::Error) -> bool {
    kind(error) == Some(ErrorKind::NotFound)
}

/// Whether we lack the rights. Someone can give them to us later.
pub fn is_denied(error: &anyhow::Error) -> bool {
    kind(error) == Some(ErrorKind::PermissionDenied)
}

/// Whether the system had no more open files or memory for us. The same may go well later.
pub fn is_short(error: &anyhow::Error) -> bool {
    has_code(error, &[libc::EMFILE, libc::ENFILE, libc::ENOMEM, libc::ENOBUFS, libc::EAGAIN])
}

/// Whether a disk could not read something, as one that is on the network when that has a problem.
pub fn is_broken(error: &anyhow::Error) -> bool {
    has_code(error, &[libc::EIO, libc::ESTALE])
}

fn has_code(error: &anyhow::Error, codes: &[i32]) -> bool {
    let mut causes = error.chain().filter_map(|cause| cause.downcast_ref::<std::io::Error>());
    causes.any(|cause| cause.raw_os_error().is_some_and(|code| codes.contains(&code)))
}

/// Whether a file is gone or damaged. Any other error says nothing about the file.
pub fn is_lost(error: &anyhow::Error) -> bool {
    use ErrorKind::{InvalidData, NotFound, UnexpectedEof};
    kind(error).is_none_or(|kind| [InvalidData, NotFound, UnexpectedEof].contains(&kind))
}

/// An error can have others as its causes, as when a log is unpacked while it is read.
fn kind(error: &anyhow::Error) -> Option<ErrorKind> {
    error.chain().find_map(|cause| cause.downcast_ref::<std::io::Error>()).map(|cause| cause.kind())
}

#[derive(Clone)]
pub struct Place {
    remote: Option<Arc<dyn Remote>>,
    path: PathBuf,
}

impl<P: AsRef<Path> + ?Sized> From<&P> for Place {
    fn from(path: &P) -> Self {
        Self { remote: None, path: path.as_ref().to_owned() }
    }
}

impl From<&Place> for Place {
    fn from(place: &Place) -> Self {
        place.clone()
    }
}

impl fmt::Display for Place {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(out, "{}{}", self.url().unwrap_or_default(), self.path.display())
    }
}

impl fmt::Debug for Place {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(out, "{self}")
    }
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        self.path == other.path && self.url() == other.url()
    }
}

impl Place {
    pub fn remote(remote: Arc<dyn Remote>, path: &str) -> Self {
        let path = format!("/{}", path.trim_matches('/'));
        Self { remote: Some(remote), path: path.into() }
    }

    fn url(&self) -> Option<&str> {
        self.remote.as_ref().map(|remote| remote.url())
    }

    /// The path, if this is on a disk.
    pub fn local(&self) -> Option<&Path> {
        self.remote.is_none().then_some(&self.path)
    }

    pub fn join(&self, name: impl AsRef<Path>) -> Self {
        Self { remote: self.remote.clone(), path: self.path.join(name) }
    }

    pub fn name(&self) -> std::borrow::Cow<'_, str> {
        self.path.file_name().unwrap_or_default().to_string_lossy()
    }

    pub fn parent(&self) -> Option<Self> {
        let path = self.path.parent()?.to_owned();
        Some(Self { remote: self.remote.clone(), path })
    }

    /// Whether this is in the folder, at any depth.
    pub fn is_in(&self, folder: &Self) -> bool {
        self.url() == folder.url()
            && self.path != folder.path
            && self.path.starts_with(&folder.path)
    }

    /// `None` when it doesn't exist.
    pub fn entry(&self) -> Result<Option<Entry>> {
        let found = match &self.remote {
            Some(remote) => remote.entry(&self.text()),
            None => match std::fs::metadata(&self.path) {
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
                found => found
                    .map_err(Into::into)
                    .and_then(|meta| entry(self.path.file_name().unwrap_or_default().into(), &meta))
                    .map(Some),
            },
        };
        found.with_context(|| format!("open {self}"))
    }

    pub fn list(&self) -> Result<Vec<Entry>> {
        let found = match &self.remote {
            Some(remote) => remote.list(&self.text()),
            None => list(&self.path),
        };
        found.with_context(|| format!("open {self}"))
    }

    /// The folders in this one, with what is in them. May leave that out for those that are `known`,
    /// where asking for it takes long. One that can't be read doesn't stop the others.
    pub fn folders(&self, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let found = match &self.remote {
            Some(remote) => remote.folders(&self.text(), known),
            None => folders(&self.path),
        };
        found.with_context(|| format!("open {self}"))
    }

    /// Reads a file from its start.
    pub fn open(&self) -> Result<Box<dyn Read + Send>> {
        let opened = match &self.remote {
            Some(remote) => remote.open(&self.text()),
            None => open_file(&self.path).map(|file| Box::new(file) as _).map_err(Into::into),
        };
        opened.with_context(|| format!("open {self}"))
    }

    /// Reads no more than the first `most` bytes of a file.
    pub fn start(&self, most: usize) -> Result<Vec<u8>> {
        if let Some(remote) = &self.remote {
            return remote.start(&self.text(), most).with_context(|| format!("read {self}"));
        }
        let mut bytes = Vec::new();
        let read = self.open()?.take(most as u64).read_to_end(&mut bytes);
        read.with_context(|| format!("read {self}"))?;
        Ok(bytes)
    }

    /// Copies a file from the disk to other storage. Others see it when it is complete, or not at
    /// all.
    pub fn put(&self, from: &Path) -> Result<()> {
        let remote = self.remote.as_ref().context("this file is on a disk")?;
        remote.put(&self.text(), from).with_context(|| format!("write {self}"))
    }

    /// Deletes a file, or a folder that is empty.
    pub fn remove(&self) -> Result<()> {
        let done = match &self.remote {
            Some(remote) => remote.remove(&self.text()),
            None if self.path.is_dir() => std::fs::remove_dir(&self.path).map_err(Into::into),
            None => std::fs::remove_file(&self.path).map_err(Into::into),
        };
        done.with_context(|| format!("delete {self}"))
    }

    /// Reads a part of a file that is not on a disk.
    pub(crate) fn read(&self, entry: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let remote = self.remote.as_ref().context("this file is on a disk")?;
        remote.read(&self.text(), entry, offset, len).with_context(|| format!("read {self}"))
    }

    /// The paths of other storage are texts, as they were made from some.
    fn text(&self) -> std::borrow::Cow<'_, str> {
        self.path.to_string_lossy()
    }
}

/// Opens nothing but a file, because others can write to the folder. A pipe would keep us waiting,
/// and a device can have no end.
pub(crate) fn open_file(path: &Path) -> std::io::Result<File> {
    open_file_with(File::options().read(true), path)
}

pub(crate) fn open_file_with(options: &mut OpenOptions, path: &Path) -> std::io::Result<File> {
    let file = options.custom_flags(libc::O_NONBLOCK).open(path)?;
    match file.metadata()?.is_file() {
        true => Ok(file),
        false => Err(std::io::Error::other("not a file")),
    }
}

/// The names in a folder, with what they are. This follows links. What is gone by now, or is a link
/// to nothing, is left out.
fn look(folder: &Path) -> Result<Vec<(OsString, std::io::Result<Metadata>)>> {
    let mut found = Vec::new();
    for file in std::fs::read_dir(folder)? {
        let file = file?;
        let meta = std::fs::metadata(file.path());
        if !meta.as_ref().is_err_and(|error| error.kind() == ErrorKind::NotFound) {
            found.push((file.file_name(), meta));
        }
    }
    Ok(found)
}

fn list(folder: &Path) -> Result<Vec<Entry>> {
    let entries = look(folder)?.into_iter().map(|(name, meta)| match meta {
        Ok(meta) => entry(name, &meta),
        // Who opens it is told what is wrong.
        Err(_) => Ok(unknown(name)),
    });
    entries.collect()
}

fn folders(folder: &Path) -> Result<Vec<Listed>> {
    let mut found = Vec::new();
    for (name, meta) in look(folder)? {
        let path = folder.join(&name);
        let (folder, files) = match meta {
            Ok(meta) if !meta.is_dir() => continue,
            Ok(meta) => (entry(name, &meta)?, list(&path).map(Some)),
            Err(error) => (unknown(name), Err(error.into())),
        };
        let files = files.with_context(|| format!("open {}", path.display()));
        found.push((folder, files));
    }
    Ok(found)
}

fn unknown(name: OsString) -> Entry {
    Entry { name, folder: false, size: 0, modified: 0 }
}

fn entry(name: OsString, meta: &Metadata) -> Result<Entry> {
    let modified = meta.modified()?.duration_since(UNIX_EPOCH).unwrap_or_default();
    Ok(Entry {
        name,
        folder: meta.is_dir(),
        size: meta.len(),
        modified: modified.as_millis() as i64,
    })
}
