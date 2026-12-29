//! Storage that is not a disk, for tests.
use anyhow::{Context, Result};
use shs_format::place::{Entry, Listed, Place, Remote};
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Keeps its files in a folder, and notes what it was asked for.
pub struct Fake {
    url: &'static str,
    pub dir: tempfile::TempDir,
    pub asked: Mutex<Vec<String>>,
    before: Mutex<Option<Before>>,
    fail: Mutex<Option<Fail>>,
    delay: Mutex<Option<Delay>>,
}

/// Gets the folder and what was asked for.
type Before = Box<dyn FnMut(&Path, &str) -> bool + Send>;
type Fail = Box<dyn Fn(&str) -> Option<std::io::Error> + Send>;
type Delay = Arc<dyn Fn(&str) + Send + Sync>;

impl Fake {
    pub fn new() -> (Arc<Self>, Place) {
        Self::with_url("fake://host")
    }

    pub fn with_url(url: &'static str) -> (Arc<Self>, Place) {
        let dir = tempfile::tempdir().unwrap();
        let (asked, before, fail, delay) = Default::default();
        let fake = Self { url, dir, asked, before, fail, delay };
        let fake = Arc::new(fake);
        (fake.clone(), Place::remote(fake, ""))
    }

    /// Calls this before each answer, until it returns true.
    #[allow(dead_code)]
    pub fn before(&self, call: impl FnMut(&Path, &str) -> bool + Send + 'static) {
        *self.before.lock().unwrap() = Some(Box::new(call));
    }

    /// Answers with these errors.
    #[allow(dead_code)]
    pub fn fail(&self, with: impl Fn(&str) -> Option<std::io::Error> + Send + 'static) {
        *self.fail.lock().unwrap() = Some(Box::new(with));
    }

    /// Calls this for each answer, which others don't wait for.
    #[allow(dead_code)]
    pub fn delay(&self, with: impl Fn(&str) + Send + Sync + 'static) {
        *self.delay.lock().unwrap() = Some(Arc::new(with));
    }

    fn at(&self, what: &str, path: &str) -> Result<Place> {
        assert!(path.starts_with('/'), "{path}");
        let asked = format!("{what} {path}");
        let delay = self.delay.lock().unwrap().clone();
        delay.iter().for_each(|delay| delay(&asked));
        let mut before = self.before.lock().unwrap();
        if before.as_mut().is_some_and(|call| call(self.dir.path(), &asked)) {
            *before = None;
        }
        let error = self.fail.lock().unwrap().as_ref().and_then(|fail| fail(&asked));
        self.asked.lock().unwrap().push(asked);
        error.map_or(Ok(()), Err)?;
        Ok(Place::from(&self.dir.path().join(&path[1..])))
    }
}

impl Remote for Fake {
    fn url(&self) -> &str {
        self.url
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        self.at("entry", path)?.entry()
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        self.at("list", path)?.list()
    }

    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let mut folders = self.at("folders", path)?.folders(known)?;
        for (folder, files) in &mut folders {
            if known(folder) {
                *files = Ok(None);
            }
        }
        Ok(folders)
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.at("read", path)?.open()?.read_to_end(&mut bytes)?;
        let part = bytes.get(offset as usize..offset as usize + len);
        Ok(part.context("this is past the end of the file")?.to_vec())
    }

    fn start(&self, path: &str, most: usize) -> Result<Vec<u8>> {
        self.at("read", path)?.start(most)
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        self.at("open", path)?.open()
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let place = self.at("put", path)?;
        let to = place.local().unwrap();
        std::fs::create_dir_all(to.parent().unwrap())?;
        std::fs::copy(from, to)?;
        Ok(())
    }

    fn remove(&self, path: &str) -> Result<()> {
        self.at("remove", path)?.remove()
    }
}
