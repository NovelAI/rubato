//! File access through the runtime seam. In production each function is the
//! `std::fs` call it replaces. A simulation that provides a [`Disk`] serves
//! every file of its nodes from it, with the crash semantics and faults it
//! chooses; SQLite reaches the same disk through a VFS of the simulation.

// `len` mirrors `std::fs::Metadata::len`, which has no `is_empty` either.
#![allow(clippy::len_without_is_empty)]

use std::ffi::OsString;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;

/// A simulated file system.
pub trait Disk {
    fn open(&self, path: &Path, opts: &OpenOptions) -> io::Result<Box<dyn DiskFile>>;
    /// The names in a directory, with whether each is a directory.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<(OsString, bool)>>;
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn hard_link(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn metadata(&self, path: &Path) -> io::Result<Metadata>;
    /// Makes the directory's entries durable, as an `fsync` of it does.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    /// Bytes that writes can still add to the volume that holds `path`.
    fn available(&self, path: &Path) -> io::Result<u64>;
}

/// An open file of a [`Disk`].
pub trait DiskFile: Send + Sync {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize>;
    fn len(&self) -> io::Result<u64>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    /// Makes the file's content durable; `data_only` as `fdatasync`.
    fn sync(&self, data_only: bool) -> io::Result<()>;
    fn try_clone(&self) -> io::Result<Box<dyn DiskFile>>;
    /// The file's inode number.
    fn ino(&self) -> u64;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Metadata {
    pub len: u64,
}

impl Metadata {
    pub fn len(&self) -> u64 {
        self.len
    }
}

/// Whether an fsync on the real disk is skipped. A simulation on the real
/// disk crashes processes but never machines, so the kernel keeps every
/// unsynced write and an fsync changes nothing that the simulation observes;
/// it costs real time, a full flush of the drive on macOS.
fn os_sync_skipped() -> bool {
    super::is_sim()
}

fn disk() -> Option<Rc<dyn Disk>> {
    if !super::is_sim() {
        return None;
    }
    super::with_sim(|s| s.disk())
}

/// Whether files are simulated on this thread.
pub fn simulated() -> bool {
    disk().is_some()
}

#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub create_new: bool,
    pub truncate: bool,
}

impl OpenOptions {
    pub fn new() -> OpenOptions {
        OpenOptions::default()
    }

    pub fn read(&mut self, v: bool) -> &mut Self {
        self.read = v;
        self
    }

    pub fn write(&mut self, v: bool) -> &mut Self {
        self.write = v;
        self
    }

    pub fn create(&mut self, v: bool) -> &mut Self {
        self.create = v;
        self
    }

    pub fn create_new(&mut self, v: bool) -> &mut Self {
        self.create_new = v;
        self
    }

    pub fn truncate(&mut self, v: bool) -> &mut Self {
        self.truncate = v;
        self
    }

    pub fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let path = path.as_ref();
        if let Some(d) = disk() {
            return Ok(File(Inner::Sim { f: d.open(path, self)?, pos: 0 }));
        }
        let f = std::fs::OpenOptions::new()
            .read(self.read)
            .write(self.write)
            .create(self.create)
            .create_new(self.create_new)
            .truncate(self.truncate)
            .open(path)?;
        Ok(File(Inner::Os(f)))
    }
}

pub struct File(Inner);

enum Inner {
    Os(std::fs::File),
    Sim { f: Box<dyn DiskFile>, pos: u64 },
}

impl File {
    pub fn open(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new().read(true).open(path)
    }

    pub fn create(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new().write(true).create(true).truncate(true).open(path)
    }

    /// The operating system's file, outside a simulated disk.
    pub fn os(&self) -> Option<&std::fs::File> {
        match &self.0 {
            Inner::Os(f) => Some(f),
            Inner::Sim { .. } => None,
        }
    }

    pub fn sync_all(&self) -> io::Result<()> {
        match &self.0 {
            Inner::Os(_) if os_sync_skipped() => Ok(()),
            Inner::Os(f) => f.sync_all(),
            Inner::Sim { f, .. } => f.sync(false),
        }
    }

    pub fn sync_data(&self) -> io::Result<()> {
        match &self.0 {
            Inner::Os(_) if os_sync_skipped() => Ok(()),
            Inner::Os(f) => f.sync_data(),
            Inner::Sim { f, .. } => f.sync(true),
        }
    }

    pub fn try_clone(&self) -> io::Result<File> {
        Ok(File(match &self.0 {
            Inner::Os(f) => Inner::Os(f.try_clone()?),
            Inner::Sim { f, pos } => Inner::Sim { f: f.try_clone()?, pos: *pos },
        }))
    }

    pub fn len(&self) -> io::Result<u64> {
        match &self.0 {
            Inner::Os(f) => Ok(f.metadata()?.len()),
            Inner::Sim { f, .. } => f.len(),
        }
    }

    /// The file's inode number, which stays with the file when it is renamed.
    pub fn ino(&self) -> io::Result<u64> {
        match &self.0 {
            Inner::Os(f) => Ok(std::os::unix::fs::MetadataExt::ino(&f.metadata()?)),
            Inner::Sim { f, .. } => Ok(f.ino()),
        }
    }

    pub fn set_len(&self, len: u64) -> io::Result<()> {
        match &self.0 {
            Inner::Os(f) => f.set_len(len),
            Inner::Sim { f, .. } => f.set_len(len),
        }
    }

    pub fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        match &self.0 {
            Inner::Os(f) => std::os::unix::fs::FileExt::read_at(f, buf, offset),
            Inner::Sim { f, .. } => f.read_at(buf, offset),
        }
    }

    pub fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        if let Inner::Os(f) = &self.0 {
            return std::os::unix::fs::FileExt::read_exact_at(f, buf, offset);
        }
        while !buf.is_empty() {
            match self.read_at(buf, offset)? {
                0 => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer")),
                n => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
            }
        }
        Ok(())
    }

    pub fn write_all_at(&self, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
        match &self.0 {
            Inner::Os(f) => std::os::unix::fs::FileExt::write_all_at(f, buf, offset),
            Inner::Sim { f, .. } => {
                while !buf.is_empty() {
                    match f.write_at(buf, offset)? {
                        0 => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
                        n => {
                            buf = &buf[n..];
                            offset += n as u64;
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            Inner::Os(f) => f.read(buf),
            Inner::Sim { f, pos } => {
                let n = f.read_at(buf, *pos)?;
                *pos += n as u64;
                Ok(n)
            }
        }
    }
}

impl Write for File {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.0 {
            Inner::Os(f) => f.write(buf),
            Inner::Sim { f, pos } => {
                let n = f.write_at(buf, *pos)?;
                *pos += n as u64;
                Ok(n)
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.0 {
            Inner::Os(f) => f.flush(),
            Inner::Sim { .. } => Ok(()),
        }
    }
}

impl Seek for File {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        match &mut self.0 {
            Inner::Os(f) => f.seek(to),
            Inner::Sim { f, pos } => {
                let next = match to {
                    SeekFrom::Start(n) => Some(n),
                    SeekFrom::Current(d) => pos.checked_add_signed(d),
                    SeekFrom::End(d) => f.len()?.checked_add_signed(d),
                };
                *pos = next.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek before the start of the file"))?;
                Ok(*pos)
            }
        }
    }
}

pub struct DirEntry {
    path: PathBuf,
    name: OsString,
    is_dir: bool,
}

impl DirEntry {
    pub fn path(&self) -> PathBuf {
        self.path.clone()
    }

    pub fn file_name(&self) -> OsString {
        self.name.clone()
    }

    pub fn is_dir(&self) -> bool {
        self.is_dir
    }
}

/// The entries of a directory, as `std::fs::read_dir` yields them.
pub fn read_dir(path: impl AsRef<Path>) -> io::Result<Box<dyn Iterator<Item = io::Result<DirEntry>>>> {
    let path = path.as_ref();
    if let Some(d) = disk() {
        let base = path.to_path_buf();
        return Ok(Box::new(d.read_dir(path)?.into_iter().map(move |(name, is_dir)| Ok(DirEntry { path: base.join(&name), name, is_dir }))));
    }
    Ok(Box::new(std::fs::read_dir(path)?.map(|e| {
        let e = e?;
        Ok(DirEntry { path: e.path(), name: e.file_name(), is_dir: e.file_type()?.is_dir() })
    })))
}

pub fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    match disk() {
        Some(d) => d.create_dir_all(path.as_ref()),
        None => std::fs::create_dir_all(path),
    }
}

pub fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    match disk() {
        Some(d) => d.remove_file(path.as_ref()),
        None => std::fs::remove_file(path),
    }
}

pub fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    match disk() {
        Some(d) => d.rename(from.as_ref(), to.as_ref()),
        None => std::fs::rename(from, to),
    }
}

pub fn hard_link(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    match disk() {
        Some(d) => d.hard_link(from.as_ref(), to.as_ref()),
        None => std::fs::hard_link(from, to),
    }
}

pub fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    match disk() {
        Some(d) => d.metadata(path.as_ref()),
        None => std::fs::metadata(path).map(|m| Metadata { len: m.len() }),
    }
}

pub fn exists(path: impl AsRef<Path>) -> bool {
    metadata(path).is_ok()
}

pub fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    if disk().is_none() {
        return std::fs::read(path);
    }
    let mut out = Vec::new();
    File::open(path)?.read_to_end(&mut out)?;
    Ok(out)
}

pub fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    String::from_utf8(read(path)?).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

pub fn write(path: impl AsRef<Path>, body: impl AsRef<[u8]>) -> io::Result<()> {
    if disk().is_none() {
        return std::fs::write(path, body);
    }
    File::create(path)?.write_all(body.as_ref())
}

/// Bytes that writes of an unprivileged process can still add to the
/// volume that holds `path`, as `statvfs` reports them. On NFS the server
/// reports them, with the export's quota applied.
pub fn available(path: impl AsRef<Path>) -> io::Result<u64> {
    if let Some(d) = disk() {
        return d.available(path.as_ref());
    }
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_ref().as_os_str().as_bytes()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    // SAFETY: an all-zero `statvfs` is a valid value of the plain C struct.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c` is a NUL-terminated path and `st` outlives the call.
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return Err(io::Error::last_os_error());
    }
    #[allow(clippy::unnecessary_cast)] // the field types differ between platforms
    Ok((st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
}

/// Fsyncs a directory, so that its entries survive a machine crash. A file
/// system that cannot fsync a directory is not an error.
pub fn sync_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let r = match disk() {
        Some(d) => d.sync_dir(path.as_ref()),
        None if os_sync_skipped() => Ok(()),
        None => std::fs::File::open(path)?.sync_all(),
    };
    match r {
        Err(e) if matches!(e.kind(), io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported) => Ok(()),
        r => r,
    }
}
