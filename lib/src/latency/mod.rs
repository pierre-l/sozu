//! Per-request latency trace, behind the `latency-trace` feature.
//!
//! The design is `doc/latency_trace.md`; this module is its milestones T1 to
//! T3. A request records the time it reached each [`Mark`], and nothing else
//! happens at run time. The offline analysis turns the differences between
//! consecutive marks into the breakdown's cells, which add up to the request's
//! total by construction. The worker loop's wall time is split separately, by
//! [`LoopAccounting`].
//!
//! A worker records once [`install`] has given it a [`RecordBuffer`]. Until
//! then [`now`] returns the unset tick without reading the clock, and a mark
//! given the unset tick is ignored. The buffer, like the `epoll_wait` ticks, is
//! thread-local: a worker is one thread, and neither `ProxySession::ready` nor
//! `Stream::generate_access_log` has a path to `Server`. E2E workers are
//! threads of one process, so each has its own.

use std::{
    cell::{Cell, RefCell},
    sync::OnceLock,
    time::Instant,
};

use rusty_ulid::Ulid;

mod dump;
mod event_loop;
mod record;

pub use self::{
    dump::{
        DEFAULT_CAPACITY, FORMAT_VERSION, MAX_CAPACITY, TraceSettings, TraceSettingsError,
        write_dump,
    },
    event_loop::{Activity, LoopAccounting, enter_activity, with_loop_accounting},
    record::{RECORD_WORDS, RecordBuffer, RecordBufferError},
};

/// The instant every tick counts from. Set by the process's first read.
static EPOCH: OnceLock<Instant> = OnceLock::new();

thread_local! {
    /// Whether this worker records: a buffer is installed. Kept apart from
    /// `BUFFER` so the hot check is one `Cell` read, not a `RefCell` borrow.
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    /// The record buffer, installed at worker start (milestone T3).
    static BUFFER: RefCell<Option<RecordBuffer>> = const { RefCell::new(None) };
    /// The latest `epoll_wait` call of this worker's loop: its entry and its
    /// return.
    static EPOLL_WAIT: Cell<(Tick, Tick)> = const { Cell::new((Tick::UNSET, Tick::UNSET)) };
}

/// Installs this worker's record buffer, which turns recording on.
pub fn install(buffer: RecordBuffer) {
    BUFFER.with_borrow_mut(|slot| *slot = Some(buffer));
    ENABLED.with(|enabled| enabled.set(true));
}

/// Removes this worker's record buffer, which turns recording off.
pub fn uninstall() -> Option<RecordBuffer> {
    ENABLED.with(|enabled| enabled.set(false));
    BUFFER.with_borrow_mut(Option::take)
}

/// Whether this worker records.
pub fn is_enabled() -> bool {
    ENABLED.with(Cell::get)
}

/// Runs `f` on this worker's record buffer, if one is installed. The dump
/// (milestone T3) goes through this.
pub fn with_buffer<R>(f: impl FnOnce(&mut RecordBuffer) -> R) -> Option<R> {
    BUFFER.with_borrow_mut(|slot| slot.as_mut().map(f))
}

/// Writes the request's record into this worker's buffer and resets the
/// trace, in one call, so the next request in the slot starts empty. A trace
/// with no mark set writes nothing. Returns whether a record was written.
pub fn record(trace: &mut RequestTrace, session_id: Ulid, request_id: Ulid) -> bool {
    let trace = std::mem::take(trace);
    if !trace.is_started() {
        return false;
    }
    BUFFER.with_borrow_mut(|slot| {
        slot.as_mut()
            .is_some_and(|buffer| buffer.push(&trace, session_id, request_id))
    })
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

/// The tick of an `Instant` already read, without reading the clock again,
/// or [`Tick::UNSET`] when this worker doesn't record. The event loop uses it
/// for the `epoll_wait` return it already reads. An `Instant` older than the
/// process's first clock read maps to tick 1; the loop's `now()` before
/// `epoll_wait` always reads first, so that never happens there.
pub fn tick_of(instant: Instant) -> Tick {
    if !is_enabled() {
        return Tick::UNSET;
    }
    let epoch = EPOCH.get_or_init(Instant::now);
    Tick((instant.saturating_duration_since(*epoch).as_nanos() as u64).max(1))
}

/// Records an `epoll_wait` call of this worker's loop, for the hooks that
/// mark `RequestWaitEntry`, `RequestEpoll`, `ResponseWaitEntry` and
/// `ResponseEpoll`.
pub fn record_epoll_wait(entry: Tick, returned: Tick) {
    debug_assert!(
        !entry.is_set() || returned >= entry,
        "a call returns after it is entered"
    );
    EPOLL_WAIT.with(|cell| cell.set((entry, returned)));
}

/// When the latest `epoll_wait` call was entered.
pub fn epoll_wait_entry() -> Tick {
    EPOLL_WAIT.with(Cell::get).0
}

/// When the latest `epoll_wait` call returned.
pub fn epoll_return() -> Tick {
    EPOLL_WAIT.with(Cell::get).1
}

/// A point in time, in nanoseconds since the process's first clock read.
/// [`Tick::UNSET`] (zero) means "not reached". Only [`now`] and [`tick_of`]
/// make one outside tests.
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
/// consecutive marks from `RequestEpoll` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Mark {
    /// The `epoll_wait` call that reported the request's first bytes was
    /// entered. It precedes the request's origin and only says whether the
    /// worker was asleep when the request arrived.
    RequestWaitEntry,
    /// That call returned: the request's origin.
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
    /// The `epoll_wait` call that reported the first response bytes was
    /// entered.
    ResponseWaitEntry,
    /// That call returned.
    ResponseEpoll,
    /// The session was dispatched for that event.
    ResponseDispatch,
    /// The response headers were parsed.
    ResponseHeaders,
    /// The last response byte was written to the client socket.
    ResponseSent,
}

impl Mark {
    pub const COUNT: usize = 12;
    pub const ALL: [Mark; Mark::COUNT] = [
        Mark::RequestWaitEntry,
        Mark::RequestEpoll,
        Mark::RequestDispatch,
        Mark::RequestHeaders,
        Mark::Routed,
        Mark::Connected,
        Mark::RequestSent,
        Mark::ResponseWaitEntry,
        Mark::ResponseEpoll,
        Mark::ResponseDispatch,
        Mark::ResponseHeaders,
        Mark::ResponseSent,
    ];

    /// The name the dump header lists, so the analysis never hard-codes the
    /// layout.
    pub const fn name(self) -> &'static str {
        match self {
            Mark::RequestWaitEntry => "request_wait_entry",
            Mark::RequestEpoll => "request_epoll",
            Mark::RequestDispatch => "request_dispatch",
            Mark::RequestHeaders => "request_headers",
            Mark::Routed => "routed",
            Mark::Connected => "connected",
            Mark::RequestSent => "request_sent",
            Mark::ResponseWaitEntry => "response_wait_entry",
            Mark::ResponseEpoll => "response_epoll",
            Mark::ResponseDispatch => "response_dispatch",
            Mark::ResponseHeaders => "response_headers",
            Mark::ResponseSent => "response_sent",
        }
    }
}

// `Mark::ALL` lists every mark once, in declaration order, so a record's word
// `3 + i` is `Mark::ALL[i]`. A mark added without updating `ALL` and `COUNT`
// isn't caught here; `RequestTrace::mark` then ignores it rather than
// panicking on the request path.
const _: () = {
    let mut index = 0;
    while index < Mark::COUNT {
        assert!(Mark::ALL[index] as usize == index);
        index += 1;
    }
};

/// The marks one request has reached. Lives in the request's `Stream` slot;
/// [`record`] writes it out and resets it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestTrace {
    at: [Tick; Mark::COUNT],
}

impl RequestTrace {
    /// Records that the request reached `mark` at `tick`. The first write of
    /// a mark wins, and an unset tick (from a worker that doesn't record) is
    /// ignored.
    pub fn mark(&mut self, mark: Mark, tick: Tick) {
        let Some(slot) = self.at.get_mut(mark as usize) else {
            debug_assert!(false, "{mark:?} is missing from Mark::ALL and Mark::COUNT");
            return;
        };
        if tick.is_set() && !slot.is_set() {
            *slot = tick;
        }
    }

    /// When the request reached `mark`, or [`Tick::UNSET`].
    pub fn at(&self, mark: Mark) -> Tick {
        self.at.get(mark as usize).copied().unwrap_or(Tick::UNSET)
    }

    /// Whether any mark is set, so the request has a record to write.
    pub fn is_started(&self) -> bool {
        self.at.iter().any(|tick| tick.is_set())
    }

    pub(crate) fn ticks(&self) -> &[Tick; Mark::COUNT] {
        &self.at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small_buffer() -> RecordBuffer {
        RecordBuffer::try_with_capacity(4).expect("a small buffer fits")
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
        trace.mark(Mark::Routed, Tick::from_nanos(5));
        assert!(trace.is_started(), "any set mark starts a trace");
    }

    #[test]
    fn without_a_buffer_ticks_are_unset() {
        assert!(!is_enabled());
        assert_eq!(now(), Tick::UNSET);
        install(small_buffer());
        let first = now();
        let second = now();
        assert!(first.is_set() && second >= first);
        assert!(uninstall().is_some());
        assert_eq!(now(), Tick::UNSET);
    }

    #[test]
    fn recording_writes_partial_traces_and_resets_the_trace() {
        install(small_buffer());
        let ulid = Ulid::from(1u128);

        // A request that never got past its headers: incomplete, but kept.
        let mut trace = RequestTrace::default();
        trace.mark(Mark::RequestHeaders, Tick::from_nanos(30));
        assert!(record(&mut trace, ulid, ulid));
        assert_eq!(trace, RequestTrace::default(), "recording resets the trace");

        // The reset trace has nothing to record.
        assert!(!record(&mut trace, ulid, ulid));
        assert_eq!(with_buffer(|buffer| buffer.len()), Some(1));

        // Without a buffer the trace is still reset.
        let _ = uninstall();
        trace.mark(Mark::Routed, Tick::from_nanos(40));
        assert!(!record(&mut trace, ulid, ulid));
        assert!(!trace.is_started());
    }

    #[test]
    fn an_instant_already_read_converts_without_a_new_read() {
        assert_eq!(tick_of(Instant::now()), Tick::UNSET, "not recording");
        install(small_buffer());
        let before = now();
        let instant = Instant::now();
        let after = now();
        let converted = tick_of(instant);
        let _ = uninstall();
        assert!(before <= converted && converted <= after);
    }

    #[test]
    fn the_epoll_wait_ticks_are_per_thread() {
        record_epoll_wait(Tick::from_nanos(40), Tick::from_nanos(42));
        assert_eq!(epoll_wait_entry(), Tick::from_nanos(40));
        assert_eq!(epoll_return(), Tick::from_nanos(42));
        let other = std::thread::spawn(epoll_return)
            .join()
            .expect("the thread runs");
        assert_eq!(other, Tick::UNSET);
    }
}
