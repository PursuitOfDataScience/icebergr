//! One line that says how far a call has got, once it has taken two seconds.
//!
//! Whoever reads and writes counts, on any thread. The line is written from R's thread, each
//! time that `runtime::check_interrupt()` looks up from the work there, and is gone when the
//! call is over. For which calls there is one is for `with_progress()` in R/progress.R to say.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use extendr_api::prelude::*;

/// So many files of so many.
struct Counter {
    done: AtomicU64,
    of: AtomicU64,
}

impl Counter {
    const fn new() -> Self {
        Self {
            done: AtomicU64::new(0),
            of: AtomicU64::new(0),
        }
    }

    /// As text, if there is anything to say.
    fn files(&self) -> Option<String> {
        let (done, of) = (self.done.load(Relaxed), self.of.load(Relaxed));
        let s = if of == 1 { "" } else { "s" };
        (of > 0).then(|| format!("{} of {} file{s}", grouped(done.min(of)), grouped(of)))
    }
}

/// Data files that are read to their end, of those that will be.
static FILES: Counter = Counter::new();
/// Files of any kind that are looked at, one after another.
static LOOKS: Counter = Counter::new();
static ROWS_READ: AtomicU64 = AtomicU64::new(0);
static ROWS_WRITTEN: AtomicU64 = AtomicU64::new(0);

/// The data files that a scan or a change reads. They count for as long as this is there: a
/// scan can be started long before the call that takes its rows.
pub struct Reading {
    files: Counter,
    rows: AtomicU64,
}

impl Reading {
    pub fn new(files: usize) -> Arc<Self> {
        FILES.of.fetch_add(files as u64, Relaxed);
        let this = Self {
            files: Counter::new(),
            rows: AtomicU64::new(0),
        };
        this.files.of.store(files as u64, Relaxed);
        Arc::new(this)
    }

    /// One of them has been read to its end.
    pub fn file(&self) {
        FILES.done.fetch_add(1, Relaxed);
        self.files.done.fetch_add(1, Relaxed);
    }

    pub fn rows(&self, rows: usize) {
        ROWS_READ.fetch_add(rows as u64, Relaxed);
        self.rows.fetch_add(rows as u64, Relaxed);
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        FILES.of.fetch_sub(self.files.of.load(Relaxed), Relaxed);
        FILES.done.fetch_sub(self.files.done.load(Relaxed), Relaxed);
        ROWS_READ.fetch_sub(self.rows.load(Relaxed), Relaxed);
    }
}

pub fn rows_written(rows: usize) {
    ROWS_WRITTEN.fetch_add(rows as u64, Relaxed);
}

/// Files are looked at for the next thing, so many of them.
pub fn will_look_at(files: usize) {
    LOOKS.done.store(0, Relaxed);
    LOOKS.of.store(files as u64, Relaxed);
}

pub fn looked_at() {
    LOOKS.done.fetch_add(1, Relaxed);
}

/// How many of them have been, for the line.
pub fn looks() -> Option<String> {
    LOOKS.files()
}

/// The line of the call that is running.
struct Line {
    /// How many calls there are inside one another. The outermost has the line.
    calls: usize,
    next: Instant,
    /// How long each version of it stays.
    every: Duration,
    /// How many characters of it there are to wipe out.
    width: usize,
}

thread_local! {
    /// On R's thread only. An Arrow stream may be read on another one, where R cannot print.
    static LINE: RefCell<Option<Line>> = const { RefCell::new(None) };
}

/// Begin a line that shows after so many seconds and changes at most every so many, or with
/// `NULL` end it.
#[extendr]
fn rs_progress(after: Nullable<f64>, every: f64) {
    let wipe = LINE.with_borrow_mut(|line| match (line.as_mut(), after) {
        (Some(line), NotNull(_)) => {
            line.calls += 1;
            0
        }
        (None, NotNull(after)) => {
            will_look_at(0);
            ROWS_WRITTEN.store(0, Relaxed);
            *line = Some(Line {
                calls: 1,
                next: Instant::now() + Duration::from_secs_f64(after),
                every: Duration::from_secs_f64(every),
                width: 0,
            });
            0
        }
        (Some(of), Null) => {
            of.calls -= 1;
            match of.calls {
                0 => line.take().map_or(0, |line| line.width),
                _ => 0,
            }
        }
        (None, Null) => 0,
    });
    print("", wipe);
}

/// Write the line anew, if there is one and it is time for it.
pub fn tick() {
    // Printing can run code of R, so the line is not held while it does.
    let written = LINE.with_borrow_mut(|line| {
        let line = line.as_mut()?;
        let now = Instant::now();
        if now < line.next {
            return None;
        }
        let text = text()?;
        line.next = now + line.every;
        let before = std::mem::replace(&mut line.width, text.len());
        Some((text, before))
    });
    if let Some((text, before)) = written {
        print(&text, before);
    }
}

/// Write `text` over the `before` characters that are there. Nothing happens if there are none.
fn print(text: &str, before: usize) {
    if text.is_empty() && before == 0 {
        return;
    }
    // SAFETY: declared in R.h, and called on R's thread.
    unsafe extern "C" {
        fn R_FlushConsole();
    }
    let blank = " ".repeat(before.saturating_sub(text.len()));
    let back = if text.is_empty() { "\r" } else { "" };
    print_r_error(format!("\r{text}{blank}{back}"));
    unsafe { R_FlushConsole() };
}

/// What there is to say, or nothing so far.
fn text() -> Option<String> {
    let rows = |rows: &AtomicU64| {
        let rows = rows.load(Relaxed);
        let s = if rows == 1 { "" } else { "s" };
        (rows > 0).then(|| format!("{} row{s}", grouped(rows)))
    };
    let read: Vec<String> = FILES.files().into_iter().chain(rows(&ROWS_READ)).collect();
    let said = [
        (!read.is_empty()).then(|| format!("read {}", read.join(", "))),
        rows(&ROWS_WRITTEN).map(|rows| format!("wrote {rows}")),
        looks().map(|files| format!("looked at {files}")),
    ];
    let said: Vec<String> = said.into_iter().flatten().collect();
    (!said.is_empty()).then(|| format!("icebergr: {}", said.join("; ")))
}

/// 1234567 as "1,234,567".
fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

extendr_module! {
    mod progress;
    fn rs_progress;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_grouped() {
        for (n, text) in [
            (0, "0"),
            (999, "999"),
            (1000, "1,000"),
            (1234567, "1,234,567"),
        ] {
            assert_eq!(grouped(n), text);
        }
    }

    #[test]
    fn only_what_is_known_is_said() {
        let files = Counter::new();
        assert_eq!(files.files(), None);
        files.of.store(1, Relaxed);
        assert_eq!(files.files().unwrap(), "0 of 1 file");
        files.of.store(1200, Relaxed);
        files.done.store(7, Relaxed);
        assert_eq!(files.files().unwrap(), "7 of 1,200 files");
        // Files that are looked at twice are not more than there are.
        files.done.store(5000, Relaxed);
        assert_eq!(files.files().unwrap(), "1,200 of 1,200 files");
    }
}
