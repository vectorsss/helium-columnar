//! A parallel `map` on threads that live only as long as the call.
//!
//! There is no lasting thread pool on purpose: after a `fork`, which Python's
//! `multiprocessing` uses on Linux, a pool has no threads in the child process, and
//! waiting for it would hang.

use std::num::NonZero;
use std::panic::resume_unwind;
use std::sync::{Mutex, PoisonError};
use std::thread;

/// How many threads to use when the caller has no preference.
pub(crate) fn default_threads() -> usize {
    thread::available_parallelism().map_or(1, NonZero::get)
}

/// Apply `f` to every item on up to `threads` threads. The results keep the order of
/// the items. A panic in `f` continues in the caller.
pub(crate) fn map<T: Send, R: Send>(
    items: Vec<T>,
    threads: usize,
    f: impl Fn(T) -> R + Sync,
) -> Vec<R> {
    let threads = threads.min(items.len());
    if threads <= 1 {
        return items.into_iter().map(f).collect();
    }
    let queue = Mutex::new(items.into_iter().enumerate());
    let work = || {
        let mut done = Vec::new();
        loop {
            let next = queue.lock().unwrap_or_else(PoisonError::into_inner).next();
            match next {
                Some((i, item)) => done.push((i, f(item))),
                None => return done,
            }
        }
    };
    let mut results: Vec<(usize, R)> = thread::scope(|scope| {
        let workers: Vec<_> = (0..threads).map(|_| scope.spawn(work)).collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap_or_else(|panic| resume_unwind(panic)))
            .collect()
    });
    results.sort_unstable_by_key(|&(i, _)| i);
    results.into_iter().map(|(_, result)| result).collect()
}

#[cfg(test)]
mod tests {
    use super::map;

    #[test]
    fn keeps_the_order() {
        for threads in [0, 1, 3, 200] {
            for n in [0, 1, 2, 100] {
                let expected: Vec<usize> = (0..n).map(|x| x * x).collect();
                assert_eq!(map((0..n).collect(), threads, |x| x * x), expected);
            }
        }
    }

    #[test]
    #[should_panic(expected = "item 7")]
    fn passes_on_panics() {
        map((0..20).collect(), 4, |x| assert!(x != 7, "item {x}"));
    }
}
