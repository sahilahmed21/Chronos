//! Base files (ADR-0005) in a directory next to the WAL: one per root, named by it, and `new`.

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use chronos_protocol::{BaseFiles, Hash, IoError};

use crate::disk::sync_parent_dir;

/// A new file is synced each time this much was added to it. A WAL sync on the same file system may
/// have to wait for everything the kernel still holds for the other file: 3.4 to 8.3 s next to a
/// file of 200 MB that is synced once at the end, 0.04 to 0.13 s like this (ext4, one NVMe disk).
const SYNC_EVERY: usize = 1 << 20;

pub struct BaseDir {
    dir: PathBuf,
    new: Option<File>,
    /// Bytes added to `new` since its last sync.
    unsynced: usize,
    /// The last file read, kept open because a build reads it block by block.
    reading: Option<(Hash, File)>,
}

impl BaseDir {
    pub fn beside(wal: &Path) -> Self {
        let mut dir = OsString::from(wal);
        dir.push(".bases");
        Self {
            dir: dir.into(),
            new: None,
            unsynced: 0,
            reading: None,
        }
    }

    fn path(&self, root: Hash) -> PathBuf {
        self.dir.join(format!("{root:?}"))
    }

    fn new_path(&self) -> PathBuf {
        self.dir.join("new")
    }

    /// Deletes every file except `keep`.
    pub fn drop_all_but(&mut self, keep: Option<Hash>) -> io::Result<()> {
        self.new = None;
        self.reading = None;
        let keep = keep.map(|root| self.path(root));
        let files = match fs::read_dir(&self.dir) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            files => files?,
        };
        for file in files {
            let path = file?.path();
            if Some(&path) != keep.as_ref() {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    /// Lets go of the last file read. A deleted file takes up space for as long as it is open.
    pub fn close(&mut self) {
        self.reading = None;
    }

    fn file(&mut self, root: Hash) -> io::Result<&mut File> {
        if self.reading.as_ref().is_none_or(|(open, _)| *open != root) {
            self.reading = Some((root, File::open(self.path(root))?));
        }
        let open = self.reading.as_mut().map(|(_, file)| file);
        open.ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn write(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if offset == 0 {
            fs::create_dir_all(&self.dir)?;
            self.new = Some(File::create(self.new_path())?);
            self.unsynced = 0;
        }
        let file = self.new.as_mut().ok_or(io::ErrorKind::NotFound)?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(bytes)?;
        self.unsynced += bytes.len();
        if self.unsynced >= SYNC_EVERY {
            file.sync_data()?;
            self.unsynced = 0;
        }
        Ok(())
    }

    fn sync(&mut self, root: Hash) -> io::Result<()> {
        self.new.take().ok_or(io::ErrorKind::NotFound)?.sync_all()?;
        self.reading = None;
        let path = self.path(root);
        fs::rename(self.new_path(), &path)?;
        sync_parent_dir(&path)?;
        // The directory itself may be new.
        sync_parent_dir(&self.dir)
    }
}

impl BaseFiles for BaseDir {
    fn size(&mut self, root: Hash) -> Result<u64, IoError> {
        let meta = self.file(root).and_then(|file| file.metadata());
        meta.map(|m| m.len()).map_err(|_| IoError::IoFailed)
    }

    fn read(&mut self, root: Hash, offset: u64, len: usize) -> Result<Vec<u8>, IoError> {
        let mut bytes = vec![0; len];
        self.file(root)
            .and_then(|file| {
                file.seek(SeekFrom::Start(offset))?;
                file.read_exact(&mut bytes)
            })
            .map_err(|_| IoError::IoFailed)?;
        Ok(bytes)
    }

    fn write_new(&mut self, offset: u64, bytes: &[u8]) -> Result<(), IoError> {
        self.write(offset, bytes).map_err(|_| IoError::IoFailed)
    }

    fn sync_new(&mut self, root: Hash) -> Result<(), IoError> {
        self.sync(root).map_err(|_| IoError::FsyncFailed)
    }
}
