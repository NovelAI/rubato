//! A SQLite VFS over `rubato::rt::fs`, registered as SQLite's default VFS in
//! the simulation's process. On a thread whose simulation has a disk, every
//! catalog, scratch index and segment index lives on that disk; elsewhere
//! each call goes to the VFS that was the default before.
//!
//! It behaves as `unix-excl`, which production runs on Linux: the first
//! lock a read-write connection takes is an exclusive lock on the file,
//! held until the connection closes, so a second process cannot open a
//! catalog that a stalled former owner still holds, and the WAL index is
//! kept in memory. Randomness, time and sleeps come from the simulation.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::path::PathBuf;
use std::ptr::null_mut;

use rubato::rt;
use rubato::rt::fs::{File, OpenOptions};
use rusqlite::ffi;

const NAME: &CStr = c"rubato-sim";

#[repr(C)]
struct VfsFile {
    base: ffi::sqlite3_file,
    state: *mut State,
}

struct State {
    file: File,
    path: PathBuf,
    node: u32,
    read_only: bool,
    delete_on_close: bool,
    /// A journal created by this open: its name must survive a machine
    /// crash, so the first sync of it also syncs its directory.
    sync_dir: bool,
    holds_lock: bool,
    ino: u64,
    shm: Vec<Box<[u8]>>,
}

thread_local! {
    /// Files whose exclusive lock a process holds: inode to process and the
    /// number of its connections that hold it. A lock belongs to the file,
    /// not its name, so a file renamed aside keeps it.
    static LOCKS: RefCell<BTreeMap<u64, (u32, usize)>> = const { RefCell::new(BTreeMap::new()) };
    static TEMP: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The state of the randomness SQLite draws on this thread.
    static RANDOM: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Starts a simulation's SQLite randomness from `seed`. SQLite keeps one
/// generator per process and seeds it from the default VFS on first use;
/// resetting it makes it seed again from this thread's state, so two
/// simulations must not run at once.
pub fn reset(seed: u64) {
    LOCKS.with(|l| l.borrow_mut().clear());
    RANDOM.with(|r| r.set(seed));
    TEMP.with(|t| t.set(0));
    unsafe { ffi::sqlite3_randomness(0, null_mut()) };
}

fn orig(vfs: *mut ffi::sqlite3_vfs) -> *mut ffi::sqlite3_vfs {
    unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs }
}

unsafe fn state<'a>(f: *mut ffi::sqlite3_file) -> &'a mut State {
    unsafe { &mut *(*(f as *mut VfsFile)).state }
}

fn path_of(name: *const c_char) -> PathBuf {
    PathBuf::from(unsafe { CStr::from_ptr(name) }.to_string_lossy().into_owned())
}

/// Registers the VFS as the default, once per process.
pub fn register() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // Lets rusqlite configure SQLite before the VFS initializes it.
        drop(rusqlite::Connection::open_in_memory().expect("an in-memory SQLite database"));
        unsafe {
            let base = ffi::sqlite3_vfs_find(std::ptr::null());
            assert!(!base.is_null(), "SQLite has a default VFS");
            let mut v: ffi::sqlite3_vfs = *base;
            v.zName = NAME.as_ptr();
            v.pAppData = base as *mut c_void;
            v.pNext = null_mut();
            v.szOsFile = (std::mem::size_of::<VfsFile>() as c_int).max((*base).szOsFile);
            v.xOpen = Some(x_open);
            v.xDelete = Some(x_delete);
            v.xAccess = Some(x_access);
            v.xFullPathname = Some(x_full_pathname);
            v.xRandomness = Some(x_randomness);
            v.xSleep = Some(x_sleep);
            v.xCurrentTime = Some(x_current_time);
            v.xCurrentTimeInt64 = Some(x_current_time_int64);
            let rc = ffi::sqlite3_vfs_register(Box::leak(Box::new(v)), 1);
            assert_eq!(rc, ffi::SQLITE_OK, "registering the simulation's VFS");
        }
    });
}

fn io_code(e: &std::io::Error, otherwise: c_int) -> c_int {
    if e.raw_os_error() == Some(libc::ENOSPC) { ffi::SQLITE_FULL } else { otherwise }
}

unsafe extern "C" fn x_open(vfs: *mut ffi::sqlite3_vfs, name: ffi::sqlite3_filename, file: *mut ffi::sqlite3_file, flags: c_int, out_flags: *mut c_int) -> c_int {
    if !rt::fs::simulated() {
        let o = orig(vfs);
        return unsafe { ((*o).xOpen.expect("xOpen"))(o, name, file, flags, out_flags) };
    }
    unsafe { (*file).pMethods = std::ptr::null() };
    let path = if name.is_null() {
        let n = TEMP.with(|t| {
            t.set(t.get() + 1);
            t.get()
        });
        PathBuf::from(format!("/tmp/sqlite-{n}"))
    } else {
        path_of(name)
    };
    let read_only = flags & ffi::SQLITE_OPEN_READONLY != 0;
    let create = flags & ffi::SQLITE_OPEN_CREATE != 0;
    let exclusive = flags & ffi::SQLITE_OPEN_EXCLUSIVE != 0;
    if name.is_null() {
        let _ = rt::fs::create_dir_all("/tmp");
    }
    let existed = rt::fs::exists(&path);
    let opened = OpenOptions::new().read(true).write(!read_only).create(create && !exclusive).create_new(create && exclusive).open(&path);
    let f = match opened {
        Ok(f) => f,
        Err(_) => return ffi::SQLITE_CANTOPEN,
    };
    let journal = flags & (ffi::SQLITE_OPEN_MAIN_JOURNAL | ffi::SQLITE_OPEN_WAL | ffi::SQLITE_OPEN_SUPER_JOURNAL) != 0;
    let ino = f.ino().unwrap_or(0);
    let st = State {
        file: f,
        path,
        node: rt::current_node(),
        read_only,
        delete_on_close: flags & ffi::SQLITE_OPEN_DELETEONCLOSE != 0,
        sync_dir: journal && !existed,
        holds_lock: false,
        ino,
        shm: Vec::new(),
    };
    unsafe {
        let vf = file as *mut VfsFile;
        (*vf).state = Box::into_raw(Box::new(st));
        (*vf).base.pMethods = &METHODS;
        if !out_flags.is_null() {
            *out_flags = flags;
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_delete(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, sync_dir: c_int) -> c_int {
    if !rt::fs::simulated() {
        let o = orig(vfs);
        return unsafe { ((*o).xDelete.expect("xDelete"))(o, name, sync_dir) };
    }
    let path = path_of(name);
    match rt::fs::remove_file(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return ffi::SQLITE_IOERR_DELETE_NOENT,
        Err(_) => return ffi::SQLITE_IOERR_DELETE,
    }
    if sync_dir != 0 && path.parent().is_some_and(|d| rt::fs::sync_dir(d).is_err()) {
        return ffi::SQLITE_IOERR_DIR_FSYNC;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_access(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, flags: c_int, out: *mut c_int) -> c_int {
    if !rt::fs::simulated() {
        let o = orig(vfs);
        return unsafe { ((*o).xAccess.expect("xAccess"))(o, name, flags, out) };
    }
    unsafe { *out = c_int::from(rt::fs::exists(path_of(name))) };
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_full_pathname(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, n: c_int, out: *mut c_char) -> c_int {
    if !rt::fs::simulated() {
        let o = orig(vfs);
        return unsafe { ((*o).xFullPathname.expect("xFullPathname"))(o, name, n, out) };
    }
    let bytes = unsafe { CStr::from_ptr(name) }.to_bytes_with_nul();
    if bytes.len() > n as usize {
        return ffi::SQLITE_CANTOPEN;
    }
    unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr() as *const c_char, out, bytes.len()) };
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_randomness(vfs: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    if !rt::is_sim() {
        let o = orig(vfs);
        return unsafe { ((*o).xRandomness.expect("xRandomness"))(o, n, out) };
    }
    // Not from the simulation's generator: SQLite draws only when it
    // seeds its own, which would shift every later draw of the simulation.
    for i in 0..n as usize {
        let x = RANDOM.with(|r| {
            let x = r.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
            r.set(x);
            let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x ^ (x >> 27)
        });
        unsafe { *out.add(i) = x as c_char };
    }
    n
}

unsafe extern "C" fn x_sleep(vfs: *mut ffi::sqlite3_vfs, us: c_int) -> c_int {
    if !rt::is_sim() {
        let o = orig(vfs);
        return unsafe { ((*o).xSleep.expect("xSleep"))(o, us) };
    }
    // Simulated time advances only while every task waits.
    us
}

unsafe extern "C" fn x_current_time(vfs: *mut ffi::sqlite3_vfs, out: *mut f64) -> c_int {
    if !rt::is_sim() {
        let o = orig(vfs);
        return unsafe { ((*o).xCurrentTime.expect("xCurrentTime"))(o, out) };
    }
    unsafe { *out = rt::wall_ns() as f64 / 86_400e9 + 2_440_587.5 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_current_time_int64(vfs: *mut ffi::sqlite3_vfs, out: *mut ffi::sqlite3_int64) -> c_int {
    if !rt::is_sim() {
        let o = orig(vfs);
        return unsafe { ((*o).xCurrentTimeInt64.expect("xCurrentTimeInt64"))(o, out) };
    }
    unsafe { *out = (rt::wall_ns() / 1_000_000) as i64 + 210_866_760_000_000 };
    ffi::SQLITE_OK
}

static METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: Some(x_shm_map),
    xShmLock: Some(x_shm_lock),
    xShmBarrier: Some(x_shm_barrier),
    xShmUnmap: Some(x_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};

unsafe extern "C" fn x_close(f: *mut ffi::sqlite3_file) -> c_int {
    let st = unsafe { Box::from_raw((*(f as *mut VfsFile)).state) };
    unsafe { (*(f as *mut VfsFile)).state = null_mut() };
    release(&st);
    if st.delete_on_close {
        let _ = rt::fs::remove_file(&st.path);
    }
    ffi::SQLITE_OK
}

fn release(st: &State) {
    if !st.holds_lock {
        return;
    }
    LOCKS.with(|l| {
        let mut l = l.borrow_mut();
        if let Some(e) = l.get_mut(&st.ino) {
            e.1 -= 1;
            if e.1 == 0 {
                l.remove(&st.ino);
            }
        }
    });
}

unsafe extern "C" fn x_read(f: *mut ffi::sqlite3_file, buf: *mut c_void, amt: c_int, off: ffi::sqlite3_int64) -> c_int {
    let st = unsafe { state(f) };
    let buf = unsafe { std::slice::from_raw_parts_mut(buf as *mut u8, amt as usize) };
    let mut done = 0;
    while done < buf.len() {
        match st.file.read_at(&mut buf[done..], off as u64 + done as u64) {
            Ok(0) => {
                buf[done..].fill(0);
                return ffi::SQLITE_IOERR_SHORT_READ;
            }
            Ok(n) => done += n,
            Err(_) => return ffi::SQLITE_IOERR_READ,
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_write(f: *mut ffi::sqlite3_file, buf: *const c_void, amt: c_int, off: ffi::sqlite3_int64) -> c_int {
    let st = unsafe { state(f) };
    let buf = unsafe { std::slice::from_raw_parts(buf as *const u8, amt as usize) };
    match st.file.write_all_at(buf, off as u64) {
        Ok(()) => ffi::SQLITE_OK,
        Err(e) => io_code(&e, ffi::SQLITE_IOERR_WRITE),
    }
}

unsafe extern "C" fn x_truncate(f: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    match unsafe { state(f) }.file.set_len(size as u64) {
        Ok(()) => ffi::SQLITE_OK,
        Err(_) => ffi::SQLITE_IOERR_TRUNCATE,
    }
}

unsafe extern "C" fn x_sync(f: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    let st = unsafe { state(f) };
    let r = if flags & ffi::SQLITE_SYNC_DATAONLY != 0 { st.file.sync_data() } else { st.file.sync_all() };
    if r.is_err() {
        return ffi::SQLITE_IOERR_FSYNC;
    }
    if st.sync_dir {
        if st.path.parent().is_some_and(|d| rt::fs::sync_dir(d).is_err()) {
            return ffi::SQLITE_IOERR_DIR_FSYNC;
        }
        st.sync_dir = false;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_size(f: *mut ffi::sqlite3_file, out: *mut ffi::sqlite3_int64) -> c_int {
    match unsafe { state(f) }.file.len() {
        Ok(n) => {
            unsafe { *out = n as i64 };
            ffi::SQLITE_OK
        }
        Err(_) => ffi::SQLITE_IOERR_FSTAT,
    }
}

unsafe extern "C" fn x_lock(f: *mut ffi::sqlite3_file, _level: c_int) -> c_int {
    let st = unsafe { state(f) };
    if st.read_only || st.holds_lock {
        return ffi::SQLITE_OK;
    }
    let ok = LOCKS.with(|l| {
        let mut l = l.borrow_mut();
        let e = l.entry(st.ino).or_insert((st.node, 0));
        if e.0 != st.node {
            return false;
        }
        e.1 += 1;
        true
    });
    if !ok {
        return ffi::SQLITE_BUSY;
    }
    st.holds_lock = true;
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_unlock(_f: *mut ffi::sqlite3_file, _level: c_int) -> c_int {
    // As unix-excl, the lock stays until the connection closes.
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_check_reserved_lock(f: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    let st = unsafe { state(f) };
    let other = LOCKS.with(|l| l.borrow().get(&st.ino).is_some_and(|e| e.0 != st.node));
    unsafe { *out = c_int::from(other) };
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_control(_f: *mut ffi::sqlite3_file, _op: c_int, _arg: *mut c_void) -> c_int {
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn x_sector_size(_f: *mut ffi::sqlite3_file) -> c_int {
    4096
}

unsafe extern "C" fn x_device_characteristics(_f: *mut ffi::sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
}

unsafe extern "C" fn x_shm_map(f: *mut ffi::sqlite3_file, region: c_int, size: c_int, extend: c_int, out: *mut *mut c_void) -> c_int {
    let st = unsafe { state(f) };
    let region = region as usize;
    while st.shm.len() <= region {
        if extend == 0 {
            unsafe { *out = null_mut() };
            return ffi::SQLITE_OK;
        }
        st.shm.push(vec![0u8; size as usize].into_boxed_slice());
    }
    unsafe { *out = st.shm[region].as_mut_ptr() as *mut c_void };
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_shm_lock(_f: *mut ffi::sqlite3_file, _offset: c_int, _n: c_int, _flags: c_int) -> c_int {
    // One connection per database: the exclusive file lock keeps others out.
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_shm_barrier(_f: *mut ffi::sqlite3_file) {}

unsafe extern "C" fn x_shm_unmap(f: *mut ffi::sqlite3_file, _delete: c_int) -> c_int {
    unsafe { state(f) }.shm.clear();
    ffi::SQLITE_OK
}

