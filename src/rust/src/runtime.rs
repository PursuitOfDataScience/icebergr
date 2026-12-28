//! A single shared tokio runtime for the lifetime of the R session.
//!
//! iceberg-rust is async throughout, while R is emphatically not. Every
//! entry point therefore drives a future to completion with `block_on` on
//! whichever thread R called us from. That thread is R's own, so it must never
//! be a runtime worker thread -- `block_on` panics if called from inside a
//! runtime -- which is why the runtime is separate from the calling thread and
//! we never re-enter.

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures::future::{Either, select};
use futures::{StreamExt, TryStreamExt};
use tokio::runtime::{Builder, Handle, Runtime as TokioRuntime};
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::progress;

/// The runtime, and the id of the process that started it.
///
/// The id is what makes a fork detectable. A `fork()` copies the `OnceLock`
/// already initialised, but not the runtime's worker threads, which only ever
/// exist in the process that spawned them, so in a forked child nothing drives
/// the timer or the IO reactor and every `block_on` waits forever. Not even
/// Ctrl-C or the timeout can end it, since both are checked when a timed slice
/// elapses, and that needs the timer. `parallel::mclapply()` forks, so any
/// icebergr call made in the parent turned each worker's first call into a hang
/// with no error at all.
///
/// Rebuilding the runtime in the child would not rescue it: every catalog
/// handle keeps the parent's runtime, and its HTTP connection pool shares
/// sockets with the parent. So a child refuses, clearly, instead.
static TOKIO: OnceLock<(u32, TokioRuntime)> = OnceLock::new();

/// The largest number of worker threads `ICEBERGR_WORKER_THREADS` may ask for.
///
/// Each thread costs a stack, and beyond the number of cores a larger value
/// buys nothing. Unbounded, a typo (or an env var holding a byte count) spawns
/// threads until the allocator gives up, which takes R down with it. Clamped
/// rather than rejected: the intent of a big number is "as parallel as you can",
/// and that is what it gets.
const MAX_WORKER_THREADS: usize = 64;

/// Default wall-clock ceiling on a single await, in seconds.
const DEFAULT_TIMEOUT_SECONDS: u64 = 300;

/// Why a wait ended before what it was waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// The user pressed Ctrl-C.
    Interrupted,
    /// `ICEBERGR_TIMEOUT_SECONDS`, which was this many, ran out.
    TimedOut(u64),
    /// This process was forked from the one the runtime belongs to.
    Forked,
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Stopped::Interrupted => f.write_str("interrupted"),
            Stopped::TimedOut(seconds) => write!(
                f,
                "gave up after {seconds}s waiting for the catalog or storage to \
                 respond. Raise or remove the ceiling with \
                 ICEBERGR_TIMEOUT_SECONDS (0 disables it)."
            ),
            Stopped::Forked => f.write_str(
                "this process was forked from one that had already used icebergr, \
                 and its async runtime does not survive a fork, so nothing here can \
                 complete. Use a PSOCK cluster, from parallel::makeCluster(), rather \
                 than parallel::mclapply(), and open the catalog inside each worker.",
            ),
        }
    }
}

impl std::error::Error for Stopped {}

/// Why `block_on()` has no result.
#[derive(Debug)]
pub enum Failed {
    /// What iceberg-rust answered.
    Iceberg(iceberg::Error),
    /// Nothing did, because the wait ended first.
    Stopped(Stopped),
}

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failed::Iceberg(e) => e.fmt(f),
            Failed::Stopped(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Failed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Failed::Iceberg(e) => e.source(),
            Failed::Stopped(_) => None,
        }
    }
}

impl From<iceberg::Error> for Failed {
    fn from(e: iceberg::Error) -> Self {
        Failed::Iceberg(e)
    }
}

impl From<Stopped> for Failed {
    fn from(e: Stopped) -> Self {
        Failed::Stopped(e)
    }
}

/// How many threads to start.
///
/// Two by default. That keeps us inside CRAN's limit on parallelism during
/// checks and is ample for work that is almost entirely IO bound; it can be
/// raised for large scans with `ICEBERGR_WORKER_THREADS`, up to
/// `MAX_WORKER_THREADS`.
fn worker_threads() -> usize {
    std::env::var("ICEBERGR_WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .map_or(2, |n| n.min(MAX_WORKER_THREADS))
}

/// How many threads there are, or would be if they were started now.
pub fn threads_taken() -> usize {
    TOKIO.get().map_or_else(worker_threads, |(_, rt)| {
        rt.handle().metrics().num_workers()
    })
}

/// The shared runtime, started on first use.
fn tokio_runtime() -> Result<&'static TokioRuntime, Stopped> {
    let (owner, rt) = TOKIO.get_or_init(|| {
        // Here because nothing reads a manifest except on this runtime.
        crate::avro::accept_any_field_name();
        let rt = Builder::new_multi_thread()
            .worker_threads(worker_threads())
            .thread_name("icebergr")
            .enable_all()
            .build()
            .expect("could not start the threads that wait for the catalog and storage");
        (std::process::id(), rt)
    });
    if owned_by_this_process(*owner) {
        Ok(rt)
    } else {
        Err(Stopped::Forked)
    }
}

/// Where to start tasks that go on while R's thread does something else, and how many of them
/// can run at the same time.
pub fn threads() -> Result<(Handle, usize), Stopped> {
    let handle = tokio_runtime()?.handle();
    Ok((handle.clone(), handle.metrics().num_workers()))
}

/// Whether the runtime recorded as started by `owner` belongs to this process.
fn owned_by_this_process(owner: u32) -> bool {
    owner == std::process::id()
}

/// How long a single await may take before it is abandoned.
///
/// `ICEBERGR_TIMEOUT_SECONDS` overrides it; `0` disables the ceiling entirely.
pub fn timeout_duration() -> Option<Duration> {
    let secs = std::env::var("ICEBERGR_TIMEOUT_SECONDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_TIMEOUT_SECONDS);
    (secs > 0).then(|| Duration::from_secs(secs))
}

/// How often to come back to R's thread and look at its interrupt flag.
///
/// Five times a second: responsive enough that Ctrl-C feels immediate, rare
/// enough to cost nothing against work measured in network round trips.
const POLL: Duration = Duration::from_millis(200);

// R's interrupt flag. R's SIGINT handler sets it, and R clears it when it
// raises the condition at its next check point -- which never comes while
// `block_on` is parked on R's own thread.
//
// Declared here because `extendr` 0.9 has no interrupt API at all: not a
// wrapper, not a binding, no mention of interrupts anywhere in its source. The
// name differs by platform, and both are exported for packages to read.
//
// Reading the flag is the safe half of R's interrupt story. The unsafe half is
// `R_CheckUserInterrupt()`, which longjmps -- straight past the pinned future
// and the open Arrow stream below, running no destructor on the way. So this
// only reads and clears, and turns the answer into an ordinary error.
#[cfg(not(target_os = "windows"))]
unsafe extern "C" {
    static mut R_interrupts_pending: std::ffi::c_int;
}
#[cfg(target_os = "windows")]
unsafe extern "C" {
    static mut UserBreak: std::ffi::c_int;
}

/// The address of whichever flag this platform calls it.
fn interrupt_flag() -> *mut std::ffi::c_int {
    #[cfg(not(target_os = "windows"))]
    {
        &raw mut R_interrupts_pending
    }
    #[cfg(target_os = "windows")]
    {
        &raw mut UserBreak
    }
}

/// Has the user pressed Ctrl-C? Clears the flag if so.
///
/// Cleared because we are about to report the interrupt ourselves, as an error
/// from this call. Leaving it set would have R raise it a second time at its
/// next check point, against whatever the caller did next.
fn take_interrupt() -> bool {
    // SAFETY: a single `int` owned by R, read and written only from R's own
    // thread -- which is this one, since `block_on` runs where R called us and
    // the loop below only looks at the flag between `rt.block_on` slices, never
    // from a runtime worker.
    unsafe {
        let flag = interrupt_flag();
        if *flag != 0 {
            *flag = 0;
            true
        } else {
            false
        }
    }
}

/// `Err` if the user has pressed Ctrl-C.
///
/// `wait()` looks at R's flag only when it has waited longer than one slice, so a
/// loop whose every step is quicker than that has to ask by itself. It is also when the user
/// hears how far the work is.
pub fn check_interrupt() -> Result<(), Stopped> {
    progress::tick();
    if take_interrupt() {
        Err(Stopped::Interrupted)
    } else {
        Ok(())
    }
}

/// Run `fut` to completion on the shared runtime, interruptibly and under a
/// timeout.
///
/// `block_on` parks R's own thread, and R only tests its interrupt flag between
/// evaluations, so a naive one makes Ctrl-C do nothing at all: a slow catalog,
/// a large scan or an object store that has stopped answering each leave the
/// session unresponsive until it finishes. So the future is polled in `POLL`
/// slices, and between slices -- back on R's thread, outside the runtime --
/// this looks at R's flag.
///
/// The timeout is the backstop for the case Ctrl-C cannot reach, such as a
/// non-interactive session. Each call is one unit of work -- a metadata
/// request, or a single record batch -- so it bounds one await rather than a
/// whole read, and a large scan is many awaits and is not truncated by it.
///
/// Giving up drops the future where it stands. A caller that was changing
/// something has to find out how far it got.
pub fn wait<F: Future>(fut: F) -> Result<F::Output, Stopped> {
    wait_for(fut, timeout_duration())
}

/// `wait()` with a limit of its own.
pub fn wait_for<F: Future>(fut: F, limit: Option<Duration>) -> Result<F::Output, Stopped> {
    let rt = tokio_runtime()?;
    let deadline = limit.map(|d| (Instant::now() + d, d));

    // Pinned once, outside the loop, so each slice resumes the same future
    // rather than restarting it. `tokio::time::timeout` on a `&mut` borrow
    // leaves the future untouched when the slice elapses.
    let mut fut = Box::pin(fut);
    loop {
        // Constructed inside the async block, not passed in already built:
        // `tokio::time::timeout` registers its `Sleep` with the current timer
        // when it is created, and creating it on R's thread -- outside any
        // runtime -- fails with "there is no reactor running, must be called
        // from the context of a Tokio 1.x runtime", which turned every catalog
        // call into an error.
        let slice = rt.block_on(async { tokio::time::timeout(POLL, &mut fut).await });
        if let Ok(out) = slice {
            return Ok(out);
        }

        check_interrupt()?;

        if let Some((at, total)) = deadline
            && Instant::now() >= at
        {
            return Err(Stopped::TimedOut(total.as_secs()));
        }
    }
}

/// `wait()` for one of iceberg-rust's operations.
pub fn block_on<T>(fut: impl Future<Output = iceberg::Result<T>>) -> Result<T, Failed> {
    Ok(wait(fut)??)
}

/// How many small requests are under way at the same time, and how many of them have the time
/// limit together.
const REQUESTS: usize = 32;
const PER_STEP: usize = 1000;

/// What `f` answers for each of the items, in their order. It is for small requests, such as
/// one for the size of a file.
pub fn each<'a, T, R, F>(items: &'a [T], f: impl Fn(&'a T) -> F) -> Result<Vec<R>, Failed>
where
    F: Future<Output = iceberg::Result<R>>,
{
    let mut out = Vec::with_capacity(items.len());
    progress::will_look_at(items.len());
    for step in items.chunks(PER_STEP) {
        let step = futures::stream::iter(step).map(&f).buffered(REQUESTS);
        let step = step.inspect(|_| progress::looked_at());
        out.extend(block_on(step.try_collect::<Vec<R>>())?);
    }
    Ok(out)
}

/// How a job of `run_all()` says that it is getting on.
#[derive(Clone)]
pub struct Progress(Arc<Notify>);

impl Progress {
    pub fn made(&self) {
        self.0.notify_one();
    }
}

/// How many jobs run at the same time. Each may be writing a file, of which the Parquet writer
/// keeps the last hundred megabytes or so.
const AT_ONCE: usize = 4;

/// Run `job` on each item, on the runtime's threads and a few at the same time, and return
/// what they return, in the order of the items.
///
/// The time limit is for the time between two signs of progress. When one job fails, or the
/// wait ends early, the others are stopped, and none of them does anything any more once this
/// returns: the files they wrote can be deleted then.
pub fn run_all<T, R, F>(items: Vec<T>, job: impl Fn(T, Progress) -> F) -> Result<Vec<R>, Failed>
where
    F: Future<Output = iceberg::Result<R>> + Send + 'static,
    R: Send + 'static,
{
    let threads = tokio_runtime()?.handle();
    let progress = Progress(Arc::default());
    let mut results: Vec<Option<R>> = items.iter().map(|_| None).collect();
    let mut waiting = items.into_iter().enumerate();
    let mut running = JoinSet::new();
    let ended = loop {
        while running.len() < AT_ONCE
            && let Some((i, item)) = waiting.next()
        {
            let job = job(item, progress.clone());
            running.spawn_on(async move { (i, job.await) }, threads);
        }
        // Each step may be quicker than the time after which `wait()` looks for an interrupt.
        if let Err(stopped) = check_interrupt() {
            break Err(stopped.into());
        }
        let step = wait(async {
            let (done, news) = (pin!(running.join_next()), pin!(progress.0.notified()));
            match select(done, news).await {
                Either::Left((done, _)) => Some(done),
                Either::Right(_) => None,
            }
        });
        match step {
            Ok(None) => {}
            Ok(Some(None)) => break Ok(()),
            Ok(Some(Some(Ok((i, Ok(result)))))) => results[i] = Some(result),
            Ok(Some(Some(Ok((_, Err(e)))))) => break Err(e.into()),
            Ok(Some(Some(Err(e)))) => break Err(internal(e.to_string()).into()),
            Err(stopped) => break Err(stopped.into()),
        }
    };
    if let Err(e) = ended {
        let _ = wait_for(running.shutdown(), None);
        return Err(e);
    }
    let results: Option<Vec<R>> = results.into_iter().collect();
    results.ok_or_else(|| internal("a job has no result".to_string()).into())
}

/// An error that is a mistake in this package.
pub fn internal(what: String) -> iceberg::Error {
    iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        format!("internal error: {what}"),
    )
}

/// The iceberg-rust runtime handle wrapping our runtime.
///
/// Passed explicitly to every catalog builder. `Runtime::current()` would
/// otherwise be called inside `load()`, which only works when already inside a
/// runtime context and would tie the catalog to whatever happened to be current.
pub fn iceberg_runtime() -> Result<iceberg::Runtime, Stopped> {
    Ok(iceberg::Runtime::new(tokio_runtime()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serialises every test in this module.
    ///
    /// They all touch process-global state -- R's interrupt flag, and
    /// `ICEBERGR_TIMEOUT_SECONDS` -- and `cargo test` runs tests in parallel,
    /// so without this they collide in three ways that all look like flakes:
    /// `raise()` setting the flag while another test is mid-`block_on`, which
    /// reads it between slices and would abort that test as "interrupted"; the
    /// timeout test's 1-second ceiling being inherited by every other
    /// `block_on`; and two tests disagreeing about whether the flag starts set.
    ///
    /// An earlier version of this module asserted the suite was
    /// single-threaded. It is not, and that claim was doing the work a lock
    /// should.
    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Run `f` with the module's globals to itself, leaving the flag clear.
    fn serialised<T>(f: impl FnOnce() -> T) -> T {
        // A test that failed must not take the others with it.
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear();
        let out = f();
        clear();
        out
    }

    /// Set the flag the way R's SIGINT handler would.
    fn raise() {
        // SAFETY: a single `int` owned by R, and `serialised` holds the lock.
        unsafe { *interrupt_flag() = 1 };
    }

    fn clear() {
        // SAFETY: as above.
        unsafe { *interrupt_flag() = 0 };
    }

    #[test]
    fn a_runtime_started_by_another_process_is_not_ours() {
        // What a forked child sees: the id recorded when the runtime started is
        // its parent's. Refusing there is what stands between mclapply() and a
        // hang with no error, so the comparison is pinned both ways.
        assert!(owned_by_this_process(std::process::id()));
        assert!(!owned_by_this_process(std::process::id().wrapping_add(1)));
    }

    #[test]
    fn take_interrupt_is_false_when_nothing_is_pending() {
        serialised(|| assert!(!take_interrupt()));
    }

    #[test]
    fn take_interrupt_sees_a_raised_flag_and_clears_it() {
        serialised(|| {
            raise();
            assert!(take_interrupt(), "a raised flag must be seen");
            assert!(
                !take_interrupt(),
                "and cleared, so R does not raise it a second time against \
                 whatever the caller does next"
            );
        });
    }

    #[test]
    fn a_future_that_finishes_inside_one_slice_returns_normally() {
        serialised(|| assert_eq!(wait(async { 41 + 1 }), Ok(42)));
    }

    #[test]
    fn a_future_spanning_several_slices_still_returns_its_value() {
        // POLL is 200ms, so this one is resumed rather than restarted -- the
        // bug a future pinned inside the loop instead of outside it would have.
        serialised(|| {
            let out = wait(async {
                tokio::time::sleep(Duration::from_millis(450)).await;
                "resumed"
            });
            assert_eq!(out, Ok("resumed"));
        });
    }

    #[test]
    fn jobs_run_together_and_their_results_keep_the_order() {
        serialised(|| {
            let job = |n: u64, progress: Progress| async move {
                // The later ones are done first.
                tokio::time::sleep(Duration::from_millis(60 - n * 5)).await;
                progress.made();
                Ok(n * 2)
            };
            let doubled = run_all((0..10).collect(), job).unwrap();
            assert_eq!(doubled, (0..10).map(|n| n * 2).collect::<Vec<_>>());
            assert_eq!(run_all(Vec::new(), job).unwrap(), Vec::<u64>::new());
        });
    }

    #[test]
    fn small_requests_are_counted_and_keep_the_order() {
        serialised(|| {
            let items: Vec<u64> = (0..2500).collect();
            let doubled = each(&items, |n| async move { Ok(n * 2) }).unwrap();
            assert_eq!(doubled, (0..2500).map(|n| n * 2).collect::<Vec<_>>());
            assert_eq!(progress::looks().unwrap(), "2,500 of 2,500 files");
        });
    }

    #[test]
    fn no_job_goes_on_after_one_has_failed() {
        serialised(|| {
            let steps = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let failed = run_all((0..20).collect(), |n: u64, _| {
                let steps = steps.clone();
                async move {
                    if n == 2 {
                        return Err(internal("third".to_string()));
                    }
                    loop {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        steps.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
            });
            let failed: Result<Vec<()>, Failed> = failed;
            assert!(failed.unwrap_err().to_string().contains("third"));
            let then = steps.load(std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(30));
            assert_eq!(steps.load(std::sync::atomic::Ordering::SeqCst), then);
        });
    }

    #[test]
    fn the_limit_for_jobs_is_the_time_without_progress() {
        serialised(|| {
            temp_env_var("ICEBERGR_TIMEOUT_SECONDS", "1", || {
                let job = |reports: bool, progress: Progress| async move {
                    for _ in 0..15 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        if reports {
                            progress.made();
                        }
                    }
                    Ok(())
                };
                assert!(run_all(vec![true], job).is_ok());
                let stopped = run_all(vec![false], job);
                assert!(matches!(
                    stopped,
                    Err(Failed::Stopped(Stopped::TimedOut(1)))
                ));
            });
        });
    }

    #[test]
    fn an_interrupt_raised_mid_flight_ends_the_call() {
        // The behaviour the poll loop exists for, without needing a signal:
        // the flag is raised from a thread while block_on is parked.
        serialised(|| {
            std::thread::spawn(|| {
                std::thread::sleep(Duration::from_millis(300));
                raise();
            });
            let out = wait(async { tokio::time::sleep(Duration::from_secs(30)).await });
            assert_eq!(out, Err(Stopped::Interrupted));
        });
    }

    #[test]
    fn the_timeout_still_fires_when_nothing_completes() {
        serialised(|| {
            temp_env_var("ICEBERGR_TIMEOUT_SECONDS", "1", || {
                let out = wait(async { tokio::time::sleep(Duration::from_secs(30)).await });
                assert_eq!(out, Err(Stopped::TimedOut(1)));
            });
        });
    }

    /// `std::env::set_var` is unsafe in edition 2024 because another thread may
    /// be reading the environment. Callers hold `TEST_LOCK`, which keeps the
    /// other tests in this module out; nothing else in the crate reads this
    /// variable except `timeout_duration`, from these same tests.
    fn temp_env_var(key: &str, value: &str, f: impl FnOnce()) {
        let old = std::env::var(key).ok();
        // SAFETY: see above.
        unsafe { std::env::set_var(key, value) };
        f();
        match old {
            // SAFETY: as above.
            Some(v) => unsafe { std::env::set_var(key, v) },
            None => unsafe { std::env::remove_var(key) },
        }
    }
}
