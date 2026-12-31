//! A process-wide pool of helper threads for indexed work such as the
//! segments and blocks of a search.
//!
//! The calling thread runs items of its own job, and idle helpers take items
//! too, so a job always progresses even when every helper is busy. Helpers
//! take one item at a time from the active jobs in turn: a long scan shares
//! the helpers with a short lookup instead of holding them until it ends.
//! Starting threads per call cost about 18 µs per thread, which dominated
//! index lookups over many segments.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::{Condvar, Mutex};

type Work = dyn Fn(usize) -> bool + Sync;

struct Job {
    /// The caller's closure with its lifetime erased. `run` returns only after
    /// the job has left the queue and no helper is running one of its items,
    /// so no helper dereferences this after the closure is gone.
    work: *const Work,
    n: usize,
    next: AtomicUsize,
    stop: AtomicBool,
    helpers_max: usize,
    state: Mutex<JobState>,
    idle: Condvar,
}

struct JobState {
    helpers: usize,
    panic: Option<Box<dyn Any + Send>>,
}

// SAFETY: `work` points to a `Sync` closure that outlives every use (see `work`).
unsafe impl Send for Job {}
unsafe impl Sync for Job {}

impl Job {
    fn has_items(&self) -> bool {
        !self.stop.load(Ordering::Relaxed) && self.next.load(Ordering::Relaxed) < self.n
    }

    /// Runs the next item. False when no item is left or the job stopped.
    fn step(&self) -> bool {
        if self.stop.load(Ordering::Relaxed) {
            return false;
        }
        let i = self.next.fetch_add(1, Ordering::Relaxed);
        if i >= self.n {
            return false;
        }
        // SAFETY: see `work`.
        let work = unsafe { &*self.work };
        match catch_unwind(AssertUnwindSafe(|| work(i))) {
            Ok(true) => true,
            Ok(false) => {
                self.stop.store(true, Ordering::Relaxed);
                false
            }
            Err(p) => {
                self.stop.store(true, Ordering::Relaxed);
                self.state.lock().panic.get_or_insert(p);
                false
            }
        }
    }
}

struct Queue {
    jobs: Vec<Arc<Job>>,
    /// Where the next helper starts looking, so that jobs take turns.
    turn: usize,
    helpers: usize,
}

struct Pool {
    queue: Mutex<Queue>,
    wake: Condvar,
}

fn pool() -> &'static Pool {
    static POOL: OnceLock<Pool> = OnceLock::new();
    POOL.get_or_init(|| Pool { queue: Mutex::new(Queue { jobs: Vec::new(), turn: 0, helpers: 0 }), wake: Condvar::new() })
}

/// Claims a helper slot in the next job, in turn, that has items left.
fn claim(q: &mut Queue) -> Option<Arc<Job>> {
    let n = q.jobs.len();
    for k in 0..n {
        let i = (q.turn + k) % n;
        let j = &q.jobs[i];
        if j.has_items() {
            let mut st = j.state.lock();
            if st.helpers < j.helpers_max {
                st.helpers += 1;
                q.turn = i + 1;
                return Some(j.clone());
            }
        }
    }
    None
}

fn helper(p: &'static Pool) {
    loop {
        let job = {
            let mut q = p.queue.lock();
            loop {
                if let Some(j) = claim(&mut q) {
                    break j;
                }
                p.wake.wait(&mut q);
            }
        };
        job.step();
        let mut st = job.state.lock();
        st.helpers -= 1;
        if st.helpers == 0 {
            job.idle.notify_all();
        }
    }
}

/// Runs `work(i)` for `i` in `0..n`, claiming indices in order, on the calling thread and
/// up to `threads - 1` helpers. `work` returns false to stop the job: items
/// not yet started are skipped. A panic in `work` stops the job and resumes on
/// the caller once no item runs.
pub fn run(n: usize, threads: usize, work: &(dyn Fn(usize) -> bool + Sync)) {
    let helpers = crate::rt::threads(threads).min(n).saturating_sub(1);
    if helpers == 0 {
        for i in 0..n {
            if !work(i) {
                return;
            }
        }
        return;
    }
    // SAFETY: only the lifetime changes; see `Job::work` for why it holds.
    let work: *const Work = unsafe { std::mem::transmute::<*const (dyn Fn(usize) -> bool + Sync + '_), *const Work>(work) };
    let job = Arc::new(Job {
        work,
        n,
        next: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        helpers_max: helpers,
        state: Mutex::new(JobState { helpers: 0, panic: None }),
        idle: Condvar::new(),
    });
    let p = pool();
    {
        let mut q = p.queue.lock();
        while q.helpers < helpers {
            std::thread::Builder::new().name("rubato-pool".into()).spawn(move || helper(p)).expect("starting a pool thread");
            q.helpers += 1;
        }
        q.jobs.push(job.clone());
    }
    p.wake.notify_all();
    while job.step() {}
    // After this no helper can claim the job; wait for those that did.
    p.queue.lock().jobs.retain(|j| !Arc::ptr_eq(j, &job));
    let mut st = job.state.lock();
    while st.helpers > 0 {
        job.idle.wait(&mut st);
    }
    if let Some(p) = st.panic.take() {
        drop(st);
        resume_unwind(p);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;
    use std::time::{Duration, Instant};

    /// Every item runs once; a stopped job skips the rest; a
    /// panic resumes on the caller and the pool keeps working; a nested job
    /// inside an item completes; and a job finishes on its caller's thread
    /// while another job holds every helper.
    #[test]
    fn jobs_run_every_item_stop_unwind_nest_and_progress_with_busy_helpers() {
        let seen: Vec<AtomicU64> = (0..1000).map(|_| AtomicU64::new(0)).collect();
        run(1000, 4, &|i| {
            seen[i].fetch_add(1, Ordering::Relaxed);
            true
        });
        assert!(seen.iter().all(|c| c.load(Ordering::Relaxed) == 1));

        let ran = AtomicUsize::new(0);
        run(1000, 4, &|i| {
            ran.fetch_add(1, Ordering::Relaxed);
            i < 10
        });
        assert!(ran.load(Ordering::Relaxed) < 100, "{} items ran after a stop", ran.load(Ordering::Relaxed));

        let r = catch_unwind(|| run(100, 4, &|i| if i == 50 { panic!("item 50") } else { true }));
        assert_eq!(*r.unwrap_err().downcast::<&str>().unwrap(), "item 50");

        let nested = AtomicUsize::new(0);
        run(8, 4, &|_| {
            run(8, 4, &|_| {
                nested.fetch_add(1, Ordering::Relaxed);
                true
            });
            true
        });
        assert_eq!(nested.load(Ordering::Relaxed), 64);

        // A long job's helpers wait until a short job, started later, ends.
        let short_done = AtomicBool::new(false);
        std::thread::scope(|sc| {
            sc.spawn(|| {
                run(64, 64, &|_| {
                    let t = Instant::now();
                    while !short_done.load(Ordering::Relaxed) {
                        assert!(t.elapsed() < Duration::from_secs(10), "the short job did not finish");
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    true
                })
            });
            std::thread::sleep(Duration::from_millis(50));
            run(10, 64, &|_| true);
            short_done.store(true, Ordering::Relaxed);
        });
    }
}
