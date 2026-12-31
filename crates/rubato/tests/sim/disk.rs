//! The simulated disk: one shared volume for every simulated machine, held
//! in memory.
//!
//! Each file has the content that processes read, and the content that
//! survives a machine crash. A write lands in the first; an `fsync` of the
//! file applies the writes since the last one to the second. A machine crash
//! resolves each write that process made since the file's last `fsync`
//! independently: it survives, is lost, or survives torn, as a prefix of
//! whole sectors, as page writeback leaves it. Writes of other machines stay
//! as they were.
//!
//! A process that ends while its machine runs on, by a crash, an exit or a
//! death at a disk access, makes its unsynced writes durable, except those a
//! failed fsync covered: the kernel closes its files, and an NFS client
//! writes back and commits a file's dirty pages when it is closed.
//!
//! Directory changes are durable at once, as an NFS server commits them
//! before it answers; production runs on NFS. (A model in which they were
//! durable only after an `fsync` of their directory, as POSIX alone
//! promises, lost the directories that rubato creates without an `fsync` of
//! their parent, such as `nodes/<node>`; journaling local file systems
//! commit them in order with the next `fsync`.)
//!
//! A process can also die at a disk access: once the access count that the
//! harness armed for its machine runs out, that access and every later one
//! fail without any effect, as for a process killed between two system
//! calls, until the harness crashes the process and starts it again.
//!
//! A machine can lose the volume, as an NFS client whose server stops
//! answering. On a soft mount every access fails with `EIO` and has no
//! effect. On a hard mount every access waits until the volume answers
//! again: it takes effect at once, as a request the server applied before
//! its answer was lost, and the process waits at its next await point until
//! the volume returns.
//!
//! TODO: MODEL A HARD-MOUNT ACCESS THAT TAKES EFFECT ONLY WHEN THE VOLUME
//! RETURNS, AS A REQUEST THAT NEVER REACHED THE SERVER AND IS RETRANSMITTED.
//!
//! Faults per machine: `EIO` from reads, writes and `fsync`s, after which,
//! as on Linux, the pages of the writes the failed `fsync` covered are
//! marked clean: they stay readable, but a later `fsync` does not write
//! them, and a crash of their machine loses them; `ENOSPC` from writes,
//! which may write a prefix first; and latency, which the process waits out
//! at its next await point (see `rubato::rt::io_wait`).
//!
//! The volume can have a quota: a write or a truncation that would take the
//! bytes of the files that have a name past it fails with `EDQUOT`, as on
//! the production volume. The free space the volume reports can lag its
//! usage by `accounting_lag`, as VAST's quota accounting lags by several
//! seconds, and reading it fails while `available_fails` is set. The quota
//! itself is enforced at each write on the current usage, which is stricter
//! than VAST: VAST enforces it on the late count and fails the `fsync` after
//! the write, possibly of another file. A file that has no name left takes
//! no space, also while it is open; on NFS an open file that is removed
//! keeps its space until it is closed, which this disk does not model.
//!
//! TODO: ENFORCE THE QUOTA ON THE LATE COUNT AT FSYNC, AS VAST DOES, SO THAT
//! A MERGE'S OVERSHOOT CAN FAIL A WAL'S FSYNC.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rubato::rt;
use rubato::rt::fs::{Disk, DiskFile, Metadata, OpenOptions};

const SECTOR: usize = 512;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Entry {
    Dir,
    File(usize),
}

#[derive(Clone, Debug)]
enum Op {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

impl Op {
    fn apply(&self, data: &mut Vec<u8>) {
        match self {
            Op::Write(off, bytes) => {
                let (off, end) = (*off as usize, *off as usize + bytes.len());
                if data.len() < end {
                    data.resize(end, 0);
                }
                data[off..end].copy_from_slice(bytes);
            }
            Op::SetLen(n) => data.resize(*n as usize, 0),
        }
    }
}

/// Where a change since the last `fsync` of its file stands.
#[derive(Clone, Copy, PartialEq, Debug)]
enum State {
    /// Not written back yet: an `fsync` makes it durable, and a crash of its
    /// machine resolves it.
    Dirty,
    /// Covered by an `fsync` that failed: readable until its machine
    /// crashes, but never durable.
    Clean,
    /// Durable already, and kept after a `Clean` change only so that the
    /// readable content keeps the order of the changes.
    Durable,
}

#[derive(Default)]
struct Inode {
    data: Vec<u8>,
    durable: Vec<u8>,
    /// Changes since the last `fsync`, in order, with the machine that made
    /// them. `data` is `durable` with these applied in order.
    pending: Vec<(u32, Op, State)>,
    /// Names of the file. An unlinked file uses no space.
    links: u32,
}

impl Inode {
    /// Makes the dirty changes of the machines `which` selects durable.
    fn make_durable(&mut self, which: impl Fn(u32) -> bool) {
        for (n, op, st) in &mut self.pending {
            if which(*n) && *st == State::Dirty {
                op.apply(&mut self.durable);
                *st = State::Durable;
            }
        }
        self.trim();
    }

    /// Drops the durable changes at the front: `durable` holds them, and
    /// every later change is applied after them when `data` is computed
    /// again.
    fn trim(&mut self) {
        let k = self.pending.iter().position(|p| p.2 != State::Durable).unwrap_or(self.pending.len());
        self.pending.drain(..k);
    }
}

/// The faults of one machine's disk access.
#[derive(Clone, Default, Debug)]
pub struct Faults {
    /// Probability that a read, write or `fsync` fails with `EIO`.
    pub eio: f64,
    /// Writes to a file whose name ends with this fail with `ENOSPC`;
    /// `Some("")` fails every write.
    pub full: Option<&'static str>,
    /// Each access takes up to this long; fsyncs take up to ten times as long.
    pub slow: Option<Duration>,
    /// Every read of a file under this path fails with `EIO`, or with
    /// `unreadable_ending` set, of such a file whose name ends with that.
    pub unreadable: Option<PathBuf>,
    pub unreadable_ending: Option<&'static str>,
    /// Listing this directory fails with `EIO`.
    pub unlistable: Option<PathBuf>,
    /// Every `fsync` of a file whose name ends with this fails with `EIO`.
    pub sync_fails_ending: Option<&'static str>,
    /// The machine cannot reach the volume.
    pub lost: Option<Lost>,
}

/// How a machine that cannot reach the volume sees its accesses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// A hard mount: each access waits until the volume answers again.
    Hangs,
    /// A soft mount: each access fails with `EIO` and has no effect.
    Fails,
}

pub struct Fs {
    rng: StdRng,
    inodes: Vec<Inode>,
    names: BTreeMap<PathBuf, Entry>,
    pub faults: BTreeMap<u32, Faults>,
    /// Disk time each machine's processes owe, waited out at their next await.
    pub debt: BTreeMap<u32, Duration>,
    pub injected: u64,
    /// Accesses left before the machine's process dies at one.
    pub kill_after: BTreeMap<u32, u32>,
    /// Machines whose process died at a disk access.
    pub dead: BTreeSet<u32>,
    pub kills: u64,
    /// Bytes of files that have a name, the limit, and the writes that it
    /// refused.
    pub used: u64,
    pub quota: Option<u64>,
    pub over_quota: u64,
    /// How long a change of `used` takes to show in the free space reported.
    pub accounting_lag: Duration,
    /// Whether reading the free space fails.
    pub available_fails: bool,
    /// The usage the free space reported shows.
    reported_used: u64,
    /// Changes of `used` that the free space reported does not show yet.
    unreported: VecDeque<(tokio::time::Instant, u64)>,
}

#[derive(Clone)]
pub struct SimDisk(pub Arc<Mutex<Fs>>);

fn err(code: i32) -> io::Error {
    io::Error::from_raw_os_error(code)
}

fn not_found() -> io::Error {
    err(libc::ENOENT)
}

/// What a fault check decides for one access.
#[derive(PartialEq)]
enum Kind {
    Read,
    Write,
    Sync,
    Meta,
}

impl Fs {
    pub fn new(seed: u64) -> Fs {
        let mut names = BTreeMap::new();
        names.insert(PathBuf::from("/"), Entry::Dir);
        Fs {
            rng: StdRng::seed_from_u64(seed ^ 0x5d15_c0de),
            inodes: Vec::new(),
            names,
            faults: BTreeMap::new(),
            debt: BTreeMap::new(),
            injected: 0,
            kill_after: BTreeMap::new(),
            dead: BTreeSet::new(),
            kills: 0,
            used: 0,
            quota: None,
            over_quota: 0,
            accounting_lag: Duration::ZERO,
            available_fails: false,
            reported_used: 0,
            unreported: VecDeque::new(),
        }
    }

    fn add_used(&mut self, delta: i64) {
        self.used = self.used.checked_add_signed(delta).expect("disk usage stays positive");
        self.unreported.push_back((tokio::time::Instant::now(), self.used));
    }

    /// Fails a change that would grow file `ino` to `len` past the quota.
    fn check_quota(&mut self, ino: usize, len: u64) -> io::Result<()> {
        let inode = &self.inodes[ino];
        let grow = len.saturating_sub(inode.data.len() as u64);
        match self.quota {
            Some(q) if inode.links > 0 && self.used + grow > q => {
                self.over_quota += 1;
                Err(err(libc::EDQUOT))
            }
            _ => Ok(()),
        }
    }

    /// Fails every access of a process that died at one, and kills the
    /// process at the access its armed count runs out at, before it acts.
    /// Also fails every access of a machine whose soft mount lost the volume.
    fn alive(&mut self, node: u32) -> io::Result<()> {
        if self.dead.contains(&node) {
            return Err(err(libc::EIO));
        }
        if self.faults.get(&node).is_some_and(|f| f.lost == Some(Lost::Fails)) {
            self.injected += 1;
            return Err(err(libc::EIO));
        }
        if let Some(n) = self.kill_after.get_mut(&node) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.kill_after.remove(&node);
                self.dead.insert(node);
                self.kills += 1;
                return Err(err(libc::EIO));
            }
        }
        Ok(())
    }

    /// One access of the current process: fails if the process died, else
    /// charges its latency and decides whether it fails. Returns the process.
    fn enter(&mut self, kind: Kind) -> io::Result<u32> {
        let node = rt::current_node();
        self.alive(node)?;
        self.access(node, kind)?;
        Ok(node)
    }

    /// Whether accesses of machine `node` wait for a volume it lost.
    pub fn hangs(&self, node: u32) -> bool {
        self.faults.get(&node).is_some_and(|f| f.lost == Some(Lost::Hangs))
    }

    /// Charges the latency of one access and decides whether it fails.
    fn access(&mut self, node: u32, kind: Kind) -> io::Result<()> {
        let f = self.faults.get(&node).cloned().unwrap_or_default();
        // An fsync takes a little time even on a healthy disk, so that
        // pushes that arrive meanwhile share the next WAL commit.
        let base = if kind == Kind::Sync { Duration::from_micros(self.rng.random_range(200..2000)) } else { Duration::ZERO };
        let extra = match f.slow {
            Some(max) if !max.is_zero() => {
                let d = Duration::from_nanos(self.rng.random_range(0..max.as_nanos() as u64));
                if kind == Kind::Sync { d * 10 } else { d }
            }
            _ => Duration::ZERO,
        };
        *self.debt.entry(node).or_default() += base + extra;
        if kind != Kind::Meta && f.eio > 0.0 && self.rng.random_bool(f.eio) {
            self.injected += 1;
            return Err(err(libc::EIO));
        }
        Ok(())
    }

    fn parent_is_dir(&self, path: &Path) -> bool {
        path.parent().is_some_and(|p| self.names.get(p) == Some(&Entry::Dir))
    }

    fn set_name(&mut self, path: &Path, e: Option<Entry>) {
        let old = match e {
            Some(e) => self.names.insert(path.to_path_buf(), e),
            None => self.names.remove(path),
        };
        if let Some(Entry::File(i)) = old {
            self.inodes[i].links -= 1;
            if self.inodes[i].links == 0 {
                self.add_used(-(self.inodes[i].data.len() as i64));
            }
        }
        if let Some(Entry::File(i)) = e {
            self.inodes[i].links += 1;
            if self.inodes[i].links == 1 {
                self.add_used(self.inodes[i].data.len() as i64);
            }
        }
    }

    fn file(&self, path: &Path) -> io::Result<usize> {
        match self.names.get(path) {
            Some(Entry::File(i)) => Ok(*i),
            Some(Entry::Dir) => Err(err(libc::EISDIR)),
            None => Err(not_found()),
        }
    }

    fn record(&mut self, node: u32, ino: usize, op: Op) {
        let inode = &mut self.inodes[ino];
        let before = inode.data.len() as i64;
        op.apply(&mut inode.data);
        let delta = if inode.links > 0 { inode.data.len() as i64 - before } else { 0 };
        inode.pending.push((node, op, State::Dirty));
        self.add_used(delta);
    }

    /// The process of machine `node` ended while its machine runs on: the
    /// kernel closes its files, and an NFS client writes back and commits
    /// a file's dirty pages at its close, so its writes become durable,
    /// except those a failed fsync covered.
    pub fn process_ended(&mut self, node: u32) {
        for inode in &mut self.inodes {
            inode.make_durable(|n| n == node);
        }
    }

    /// A machine crash of `node`: each of its writes since the last fsync
    /// survives, is lost, or survives torn, and those a failed fsync covered
    /// are lost. Returns the files whose writes were lost or torn, with how
    /// many.
    pub fn crash_machine(&mut self, node: u32) -> BTreeMap<String, usize> {
        let mut damaged: BTreeMap<String, usize> = BTreeMap::new();
        let paths: BTreeMap<usize, String> =
            self.names.iter().filter_map(|(p, e)| if let Entry::File(i) = e { Some((*i, p.to_string_lossy().into_owned())) } else { None }).collect();
        for ino in 0..self.inodes.len() {
            let mut lost = 0;
            if !self.inodes[ino].pending.iter().any(|(n, _, st)| *n == node && *st != State::Durable) {
                continue;
            }
            let pending = std::mem::take(&mut self.inodes[ino].pending);
            let mut durable = self.inodes[ino].durable.clone();
            let mut rest = Vec::new();
            for (n, op, st) in pending {
                if n != node || st == State::Durable {
                    rest.push((n, op, st));
                    continue;
                }
                if st == State::Clean {
                    lost += 1;
                    continue;
                }
                match (self.rng.random_range(0..3u32), &op) {
                    (0, _) => {
                        op.apply(&mut durable);
                        rest.push((n, op, State::Durable));
                    }
                    (1, Op::Write(off, bytes)) if bytes.len() > SECTOR => {
                        let keep = self.rng.random_range(1..bytes.len().div_ceil(SECTOR)) * SECTOR;
                        let torn = Op::Write(*off, bytes[..keep].to_vec());
                        torn.apply(&mut durable);
                        rest.push((n, torn, State::Durable));
                        lost += 1;
                    }
                    _ => lost += 1,
                }
            }
            let mut data = durable.clone();
            for (_, op, _) in &rest {
                op.apply(&mut data);
            }
            let inode = &mut self.inodes[ino];
            let delta = if inode.links > 0 { data.len() as i64 - inode.data.len() as i64 } else { 0 };
            (inode.durable, inode.data, inode.pending) = (durable, data, rest);
            inode.trim();
            self.add_used(delta);
            if lost > 0 {
                *damaged.entry(paths.get(&ino).cloned().unwrap_or_else(|| format!("(unlinked inode {ino})"))).or_default() += lost;
            }
        }
        damaged
    }

}

struct Handle {
    fs: Arc<Mutex<Fs>>,
    path: PathBuf,
    ino: usize,
    read: bool,
    write: bool,
}

impl DiskFile for Handle {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        if !self.read {
            return Err(err(libc::EBADF));
        }
        let mut fs = self.fs.lock();
        let node = fs.enter(Kind::Read)?;
        if fs.faults.get(&node).is_some_and(|f| {
            f.unreadable.as_ref().is_some_and(|p| self.path.starts_with(p)) && f.unreadable_ending.is_none_or(|e| self.path.as_os_str().to_string_lossy().ends_with(e))
        }) {
            fs.injected += 1;
            return Err(err(libc::EIO));
        }
        let data = &fs.inodes[self.ino].data;
        let off = (offset as usize).min(data.len());
        let n = buf.len().min(data.len() - off);
        buf[..n].copy_from_slice(&data[off..off + n]);
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        if !self.write {
            return Err(err(libc::EBADF));
        }
        let node = rt::current_node();
        let mut fs = self.fs.lock();
        fs.alive(node)?;
        fs.check_quota(self.ino, offset + buf.len() as u64)?;
        let full = fs.faults.get(&node).and_then(|f| f.full).is_some_and(|x| self.path.to_string_lossy().ends_with(x));
        let failed = fs.access(node, Kind::Write).err().or_else(|| full.then(|| err(libc::ENOSPC)));
        if let Some(e) = failed {
            // A failing write may still have written a prefix.
            if buf.len() > SECTOR && fs.rng.random_bool(0.5) {
                let keep = fs.rng.random_range(1..buf.len().div_ceil(SECTOR)) * SECTOR;
                fs.record(node, self.ino, Op::Write(offset, buf[..keep].to_vec()));
                return Ok(keep);
            }
            if full {
                fs.injected += 1;
            }
            return Err(e);
        }
        fs.record(node, self.ino, Op::Write(offset, buf.to_vec()));
        Ok(buf.len())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.fs.lock().inodes[self.ino].data.len() as u64)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut fs = self.fs.lock();
        let node = fs.enter(Kind::Write)?;
        fs.check_quota(self.ino, len)?;
        fs.record(node, self.ino, Op::SetLen(len));
        Ok(())
    }

    fn sync(&self, _data_only: bool) -> io::Result<()> {
        let node = rt::current_node();
        let mut fs = self.fs.lock();
        fs.alive(node)?;
        let failing = fs.faults.get(&node).and_then(|f| f.sync_fails_ending).is_some_and(|x| self.path.to_string_lossy().ends_with(x));
        let synced = if failing {
            fs.injected += 1;
            Err(err(libc::EIO))
        } else {
            fs.access(node, Kind::Sync)
        };
        if let Err(e) = synced {
            // As on Linux, the pages the failed fsync covered are marked
            // clean: they stay readable but never reach the disk.
            for p in &mut fs.inodes[self.ino].pending {
                if p.0 == node && p.2 == State::Dirty {
                    p.2 = State::Clean;
                }
            }
            return Err(e);
        }
        fs.inodes[self.ino].make_durable(|_| true);
        Ok(())
    }

    fn ino(&self) -> u64 {
        self.ino as u64
    }

    fn try_clone(&self) -> io::Result<Box<dyn DiskFile>> {
        Ok(Box::new(Handle { fs: self.fs.clone(), path: self.path.clone(), ino: self.ino, read: self.read, write: self.write }))
    }
}

impl Disk for SimDisk {
    fn open(&self, path: &Path, o: &OpenOptions) -> io::Result<Box<dyn DiskFile>> {
        let mut fs = self.0.lock();
        let node = fs.enter(Kind::Meta)?;
        let ino = match fs.names.get(path).copied() {
            Some(Entry::Dir) => return Err(err(libc::EISDIR)),
            Some(Entry::File(_)) if o.create_new => return Err(err(libc::EEXIST)),
            Some(Entry::File(i)) => {
                if o.truncate && o.write && !fs.inodes[i].data.is_empty() {
                    fs.record(node, i, Op::SetLen(0));
                }
                i
            }
            None if !(o.create || o.create_new) || !o.write => return Err(not_found()),
            None if !fs.parent_is_dir(path) => return Err(not_found()),
            None => {
                fs.inodes.push(Inode::default());
                let i = fs.inodes.len() - 1;
                fs.set_name(path, Some(Entry::File(i)));
                i
            }
        };
        Ok(Box::new(Handle { fs: self.0.clone(), path: path.to_path_buf(), ino, read: o.read, write: o.write }))
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<(OsString, bool)>> {
        let mut fs = self.0.lock();
        let node = fs.enter(Kind::Meta)?;
        if fs.faults.get(&node).is_some_and(|f| f.unlistable.as_deref() == Some(path)) {
            fs.injected += 1;
            return Err(err(libc::EIO));
        }
        match fs.names.get(path) {
            Some(Entry::Dir) => {}
            Some(_) => return Err(err(libc::ENOTDIR)),
            None => return Err(not_found()),
        }
        Ok(fs
            .names
            .range(path.to_path_buf()..)
            .skip(1)
            .take_while(|(p, _)| p.starts_with(path))
            .filter(|(p, _)| p.parent() == Some(path))
            .map(|(p, e)| (p.file_name().expect("a child has a name").to_os_string(), *e == Entry::Dir))
            .collect())
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Meta)?;
        let mut missing = Vec::new();
        for p in path.ancestors() {
            match fs.names.get(p) {
                Some(Entry::Dir) => break,
                Some(_) => return Err(err(libc::ENOTDIR)),
                None => missing.push(p.to_path_buf()),
            }
        }
        for p in missing.into_iter().rev() {
            fs.set_name(&p, Some(Entry::Dir));
        }
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Meta)?;
        fs.file(path)?;
        fs.set_name(path, None);
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Meta)?;
        let i = fs.file(from)?;
        if !fs.parent_is_dir(to) {
            return Err(not_found());
        }
        if fs.names.get(to) == Some(&Entry::Dir) {
            return Err(err(libc::EISDIR));
        }
        fs.set_name(to, Some(Entry::File(i)));
        if from != to {
            fs.set_name(from, None);
        }
        Ok(())
    }

    fn hard_link(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Meta)?;
        let i = fs.file(from)?;
        if fs.names.contains_key(to) {
            return Err(err(libc::EEXIST));
        }
        if !fs.parent_is_dir(to) {
            return Err(not_found());
        }
        fs.set_name(to, Some(Entry::File(i)));
        Ok(())
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Meta)?;
        match fs.names.get(path) {
            Some(Entry::Dir) => Ok(Metadata { len: 0 }),
            Some(Entry::File(i)) => Ok(Metadata { len: fs.inodes[*i].data.len() as u64 }),
            None => Err(not_found()),
        }
    }

    fn available(&self, _path: &Path) -> io::Result<u64> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Meta)?;
        if fs.available_fails {
            return Err(err(libc::EIO));
        }
        let now = tokio::time::Instant::now();
        while let Some(&(at, used)) = fs.unreported.front()
            && now.saturating_duration_since(at) >= fs.accounting_lag
        {
            fs.reported_used = used;
            fs.unreported.pop_front();
        }
        Ok(fs.quota.map_or(u64::MAX, |q| q.saturating_sub(fs.reported_used)))
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.enter(Kind::Sync)?;
        if fs.names.get(path) != Some(&Entry::Dir) {
            return Err(not_found());
        }
        Ok(())
    }
}
