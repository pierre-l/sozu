//! Per-request latency trace, behind the `latency-trace` feature.
//!
//! The design is `doc/latency_trace.md`; this module is its milestone T1. A
//! request records the time it reached each [`Mark`], and nothing else
//! happens at run time. The offline analysis turns the differences between
//! consecutive marks into the breakdown's cells, which add up to the request's
//! total by construction.
//!
//! A worker records nothing until [`set_enabled`] is called: until then
//! [`now`] returns the unset tick without reading the clock, and a mark given
//! the unset tick is ignored.

use std::{cell::Cell, sync::OnceLock, time::Instant};

mod record;

pub use self::record::{RECORD_WORDS, RecordBuffer, RecordBufferError};

/// The instant every tick counts from. Set by the first read.
static EPOCH: OnceLock<Instant> = OnceLock::new();

thread_local! {
    /// Whether this worker records; set at worker start (milestone T3).
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    /// The latest `epoll_wait` return of this worker's loop. Thread-local
    /// because a worker is one thread and `ProxySession::ready` carries no
    /// tick; e2e workers are threads of one process, so each has its own.
    static EPOLL_RETURN: Cell<Tick> = const { Cell::new(Tick::UNSET) };
}

/// Turns recording on or off for this worker thread.
pub fn set_enabled(enabled: bool) {
    ENABLED.with(|cell| cell.set(enabled));
}

/// Whether this worker thread records.
pub fn is_enabled() -> bool {
    ENABLED.with(Cell::get)
}

/// Reads the clock, or returns [`Tick::UNSET`] without reading it when this
/// worker doesn't record.
#[inline]
pub fn now() -> Tick {
    if !is_enabled() {
        return Tick::UNSET;
    }
    let epoch = EPOCH.get_or_init(Instant::now);
    // Unset is 0, so a real tick is at least 1; `u64` nanoseconds cover 584
    // years of uptime.
    Tick((epoch.elapsed().as_nanos() as u64).max(1))
}

/// Records an `epoll_wait` return of this worker's loop, for the hooks that
/// mark `RequestEpoll` and `ResponseEpoll`.
pub fn record_epoll_return(tick: Tick) {
    EPOLL_RETURN.with(|cell| cell.set(tick));
}

/// The latest `epoll_wait` return recorded by this worker's loop.
pub fn epoll_return() -> Tick {
    EPOLL_RETURN.with(Cell::get)
}

/// A point in time, in nanoseconds since the worker's first clock read.
/// [`Tick::UNSET`] (zero) means "not reached". Only [`now`] makes one outside
/// tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(u64);

impl Tick {
    pub const UNSET: Tick = Tick(0);

    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    pub const fn is_set(self) -> bool {
        self.0 != 0
    }

    #[cfg(test)]
    const fn from_nanos(nanos: u64) -> Tick {
        Tick(nanos)
    }
}

/// The points a request passes through inside a worker, in the order it
/// reaches them (`doc/latency_trace.md` §2.1). The record stores them in this
/// order, and the analysis computes each cell as the difference between two
/// consecutive marks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Mark {
    /// The `epoll_wait` call that reported the request's first bytes returned.
    RequestEpoll,
    /// The session was dispatched for that event.
    RequestDispatch,
    /// The request headers were parsed.
    RequestHeaders,
    /// Routing, authentication, the IP gate and header edits were done.
    Routed,
    /// The backend connection was usable.
    Connected,
    /// The request was fully written to the backend socket.
    RequestSent,
    /// The `epoll_wait` call that reported the first response bytes returned.
    ResponseEpoll,
    /// The session was dispatched for that event.
    ResponseDispatch,
    /// The response headers were parsed.
    ResponseHeaders,
    /// The last response byte was written to the client socket.
    ResponseSent,
}

impl Mark {
    pub const COUNT: usize = 10;
    pub const ALL: [Mark; Mark::COUNT] = [
        Mark::RequestEpoll,
        Mark::RequestDispatch,
        Mark::RequestHeaders,
        Mark::Routed,
        Mark::Connected,
        Mark::RequestSent,
        Mark::ResponseEpoll,
        Mark::ResponseDispatch,
        Mark::ResponseHeaders,
        Mark::ResponseSent,
    ];

    /// The name the dump header lists, so the analysis never hard-codes the
    /// layout.
    pub const fn name(self) -> &'static str {
        match self {
            Mark::RequestEpoll => "request_epoll",
            Mark::RequestDispatch => "request_dispatch",
            Mark::RequestHeaders => "request_headers",
            Mark::Routed => "routed",
            Mark::Connected => "connected",
            Mark::RequestSent => "request_sent",
            Mark::ResponseEpoll => "response_epoll",
            Mark::ResponseDispatch => "response_dispatch",
            Mark::ResponseHeaders => "response_headers",
            Mark::ResponseSent => "response_sent",
        }
    }
}

/// The marks one request has reached. Lives in the request's `Stream` slot,
/// and is reset when a new request starts in it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestTrace {
    at: [Tick; Mark::COUNT],
}

impl RequestTrace {
    /// Records that the request reached `mark` at `tick`. The first write of
    /// a mark wins, and an unset tick (from a worker that doesn't record) is
    /// ignored.
    pub fn mark(&mut self, mark: Mark, tick: Tick) {
        let slot = &mut self.at[mark as usize];
        if tick.is_set() && !slot.is_set() {
            *slot = tick;
        }
        debug_assert!(!tick.is_set() || self.at[mark as usize].is_set());
    }

    /// When the request reached `mark`, or [`Tick::UNSET`].
    pub fn at(&self, mark: Mark) -> Tick {
        self.at[mark as usize]
    }

    /// Whether the request was traced at all: its first bytes were marked.
    pub fn is_started(&self) -> bool {
        self.at(Mark::RequestEpoll).is_set()
    }

    pub(crate) fn ticks(&self) -> &[Tick; Mark::COUNT] {
        &self.at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_are_in_request_order() {
        let mut sorted = Mark::ALL;
        sorted.sort();
        assert_eq!(sorted, Mark::ALL);
        for (index, mark) in Mark::ALL.into_iter().enumerate() {
            assert_eq!(mark as usize, index);
        }
    }

    #[test]
    fn the_first_write_of_a_mark_wins() {
        let mut trace = RequestTrace::default();
        trace.mark(Mark::Routed, Tick::from_nanos(10));
        trace.mark(Mark::Routed, Tick::from_nanos(20));
        assert_eq!(trace.at(Mark::Routed), Tick::from_nanos(10));
    }

    #[test]
    fn an_unset_tick_is_ignored() {
        let mut trace = RequestTrace::default();
        trace.mark(Mark::RequestEpoll, Tick::UNSET);
        assert!(!trace.is_started());
        trace.mark(Mark::RequestEpoll, Tick::from_nanos(5));
        assert!(trace.is_started());
    }

    #[test]
    fn a_worker_that_does_not_record_reads_no_clock() {
        set_enabled(false);
        assert_eq!(now(), Tick::UNSET);
        set_enabled(true);
        let first = now();
        let second = now();
        set_enabled(false);
        assert!(first.is_set() && second >= first);
    }

    #[test]
    fn the_epoll_return_is_per_thread() {
        record_epoll_return(Tick::from_nanos(42));
        assert_eq!(epoll_return(), Tick::from_nanos(42));
        let other = std::thread::spawn(epoll_return)
            .join()
            .expect("the thread runs");
        assert_eq!(other, Tick::UNSET);
    }
}
