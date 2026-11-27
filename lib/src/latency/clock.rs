//! The trace's clock, the per-worker turn state, and the pass token.
//!
//! A [`Tick`] is nanoseconds since the worker's first clock read, taken from
//! `Instant` (monotonic). The TSC may replace the source later, behind the
//! same type, if milestone T5 measures that the clock matters
//! (`doc/latency_trace.md` §7). Each reading is converted to nanoseconds once,
//! when the tick is made, so differences of ticks add up exactly.
//!
//! The turn state is thread-local because a worker is one thread and its
//! sessions can't be handed a tick through `ProxySession::ready`: the event
//! loop (`Server::run`, `lib/src/server.rs`, milestone T2) records each
//! `epoll_wait` return with [`record_epoll_return`], and
//! [`PassCounter::begin`] reads it. E2E workers are threads of one test
//! process, so each has its own state.

use std::{cell::Cell, sync::OnceLock, time::Instant};

use super::Side;

/// The instant every tick counts from. Set by the first read.
static EPOCH: OnceLock<Instant> = OnceLock::new();

thread_local! {
    /// Whether this worker traces; set at worker start (milestone T3).
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    /// The latest `epoll_wait` return of this worker's loop, and the one
    /// before it.
    static TURN: Cell<(Option<Tick>, Option<Tick>)> = const { Cell::new((None, None)) };
}

/// Turns tracing on or off for this worker thread. Until it is on, every pass
/// is disabled, no clock is read, and every hook returns at once.
pub fn set_enabled(enabled: bool) {
    ENABLED.with(|cell| cell.set(enabled));
}

/// Whether this worker thread traces.
pub fn is_enabled() -> bool {
    ENABLED.with(Cell::get)
}

/// Records an `epoll_wait` return of this worker's loop. The pass that serves
/// one of its events closes the wait it ends there, and the previous return
/// bounds when that event's data arrived (`unseen_bound`).
pub fn record_epoll_return(tick: Tick) {
    TURN.with(|turn| {
        let (current, _) = turn.get();
        turn.set((Some(tick), current));
    });
}

fn turn() -> (Option<Tick>, Option<Tick>) {
    TURN.with(Cell::get)
}

/// A point in time, in nanoseconds since the worker's first clock read.
///
/// [`Tick::now`] is the only way to read one outside tests, and there is no
/// public subtraction: durations are computed inside this module only, by
/// the cursor, so they always land in a cell.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(u64);

impl Tick {
    /// The worker's first clock read.
    pub(super) const ZERO: Tick = Tick(0);

    /// Reads the clock.
    #[inline]
    pub fn now() -> Tick {
        let epoch = EPOCH.get_or_init(Instant::now);
        // `u64` nanoseconds cover 584 years of uptime.
        Tick(epoch.elapsed().as_nanos() as u64)
    }

    /// Nanoseconds since the worker's first clock read. A record's origin is
    /// written this way; the analysis aligns it with the wall clock through
    /// the dump header's (tick, wall-clock) pair.
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Nanoseconds from `earlier` to `self`, zero if `earlier` is later.
    pub(super) const fn saturating_since(self, earlier: Tick) -> u64 {
        self.0.saturating_sub(earlier.0)
    }

    #[cfg(test)]
    pub(super) const fn from_nanos(nanos: u64) -> Tick {
        Tick(nanos)
    }
}

/// Numbers a session's passes and remembers a pending loop-budget yield.
/// Lives in the session's mux context.
#[derive(Debug, Default)]
pub struct PassCounter {
    last_id: u64,
    pending_yield: bool,
}

impl PassCounter {
    /// Starts a pass serving an `epoll_wait` event from `side`. The wait it
    /// ends is closed at this turn's `epoll_wait` return.
    pub fn begin(&mut self, side: Side) -> Pass {
        if !is_enabled() {
            return Pass::DISABLED;
        }
        let (epoll_return, previous_return) = turn();
        self.begin_at(Tick::now(), epoll_return, previous_return, side)
    }

    /// Starts a pass no `epoll_wait` event prompted: a timer, a resumed
    /// yield, a shutdown drive. The whole wait it ends is charged to `side`.
    pub fn begin_unprompted(&mut self, side: Side) -> Pass {
        if !is_enabled() {
            return Pass::DISABLED;
        }
        self.begin_at(Tick::now(), None, None, side)
    }

    /// Records that the session yielded on its loop budget: the next pass's
    /// waits were the worker's doing, so they are `Busy`.
    pub fn note_yield(&mut self) {
        self.pending_yield = true;
    }

    /// Starts an active pass at explicit ticks; tests drive the cursor
    /// through it.
    pub(super) fn begin_at(
        &mut self,
        entry: Tick,
        epoll_return: Option<Tick>,
        previous_return: Option<Tick>,
        side: Side,
    ) -> Pass {
        // Id 0 belongs to the disabled and outside passes, so active ids
        // start at 1; 2⁶⁴ passes never wrap in practice.
        self.last_id = self.last_id.wrapping_add(1).max(1);
        // A return after the entry would make the epoll-to-dispatch interval
        // negative; it can't happen with a monotonic clock, and the cursor
        // would clamp it anyway.
        let epoll_return = epoll_return.map(|tick| tick.min(entry));
        let pass = Pass {
            state: PassState::Active,
            id: self.last_id,
            entry,
            epoll_return,
            previous_return,
            side,
            after_yield: std::mem::take(&mut self.pending_yield),
        };
        debug_assert!(pass.id != 0 && pass.is_active());
        debug_assert!(!self.pending_yield, "a yield is consumed by one pass");
        pass
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PassState {
    /// Tracing is off on this worker: every hook returns at once.
    Disabled,
    /// No pass is running. A hook given this is a misplaced hook.
    Outside,
    Active,
}

/// One pass of a session: one call of its outer `ready`, `timeout`, `close`
/// or `shutting_down` wrapper. Every trace transition takes one.
///
/// The wrapper stores the pass in the session's mux context for the hooks to
/// reach, and stores [`Pass::outside`] back when it returns, so a hook that
/// runs between passes is caught (a `debug_assert!` failure) rather than
/// stamping with a stale pass.
#[derive(Clone, Copy, Debug)]
pub struct Pass {
    pub(super) state: PassState,
    pub(super) id: u64,
    /// When the session was dispatched.
    pub(super) entry: Tick,
    /// The `epoll_wait` return whose event this pass serves.
    pub(super) epoll_return: Option<Tick>,
    /// The `epoll_wait` return before it.
    pub(super) previous_return: Option<Tick>,
    /// The side whose event started the pass.
    pub(super) side: Side,
    /// The session yielded on its loop budget before this pass.
    pub(super) after_yield: bool,
}

impl Pass {
    /// No pass is running.
    pub const OUTSIDE: Pass = Pass::inert(PassState::Outside);
    const DISABLED: Pass = Pass::inert(PassState::Disabled);

    const fn inert(state: PassState) -> Pass {
        Pass {
            state,
            id: 0,
            entry: Tick::ZERO,
            epoll_return: None,
            previous_return: None,
            side: Side::Client,
            after_yield: false,
        }
    }

    /// What the wrapper stores back once the pass is over: [`Pass::OUTSIDE`],
    /// or the disabled pass again on a worker that doesn't trace.
    pub fn outside(&self) -> Pass {
        match self.state {
            PassState::Disabled => Pass::DISABLED,
            PassState::Outside | PassState::Active => Pass::OUTSIDE,
        }
    }

    /// Whether this pass traces.
    pub fn is_active(&self) -> bool {
        self.state == PassState::Active
    }

    /// Reads the clock, or returns a zero tick without reading it when the
    /// pass is not active. Hook sites call this once and hand the tick to
    /// the trace.
    #[inline]
    pub fn now(&self) -> Tick {
        if self.is_active() {
            Tick::now()
        } else {
            Tick::ZERO
        }
    }

    /// When the session was dispatched.
    pub fn entry(&self) -> Tick {
        self.entry
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticks_are_monotonic() {
        let first = Tick::now();
        let second = Tick::now();
        assert!(second >= first);
        assert_eq!(first.saturating_since(second), 0);
    }

    #[test]
    fn a_disabled_worker_hands_out_disabled_passes() {
        set_enabled(false);
        let mut passes = PassCounter::default();
        let pass = passes.begin(Side::Client);
        assert_eq!(pass.state, PassState::Disabled);
        assert_eq!(pass.now(), Tick::ZERO, "a disabled pass reads no clock");
        assert_eq!(pass.outside().state, PassState::Disabled);
        assert_eq!(passes.last_id, 0, "a disabled pass takes no id");
    }

    #[test]
    fn an_enabled_worker_feeds_the_turn_into_its_passes() {
        set_enabled(true);
        // Tiny ticks, so they precede the real-clock entry `begin` reads.
        record_epoll_return(Tick::from_nanos(1));
        record_epoll_return(Tick::from_nanos(2));
        let mut passes = PassCounter::default();
        passes.note_yield();
        let first = passes.begin(Side::Backend);
        let second = passes.begin_unprompted(Side::Client);
        set_enabled(false);

        assert_eq!((first.id, second.id), (1, 2));
        assert_eq!(first.epoll_return, Some(Tick::from_nanos(2)));
        assert_eq!(first.previous_return, Some(Tick::from_nanos(1)));
        assert!(first.after_yield && !second.after_yield);
        assert_eq!(second.epoll_return, None);
        assert_eq!(first.outside().state, PassState::Outside);
    }

    #[test]
    fn an_epoll_return_after_the_entry_is_capped() {
        let mut passes = PassCounter::default();
        let pass = passes.begin_at(
            Tick::from_nanos(200),
            Some(Tick::from_nanos(250)),
            None,
            Side::Client,
        );
        assert_eq!(pass.epoll_return, Some(Tick::from_nanos(200)));
    }
}
