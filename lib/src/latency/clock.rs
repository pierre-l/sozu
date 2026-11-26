//! The trace's clock and the pass token.
//!
//! A [`Tick`] is nanoseconds since the worker's first clock read, taken from
//! `Instant` (monotonic). The TSC may replace the source later, behind the
//! same type, if milestone T5 measures that the clock matters
//! (`doc/latency_trace.md` §7). Each reading is converted to nanoseconds once,
//! when the tick is made, so differences of ticks add up exactly.

use std::{sync::OnceLock, time::Instant};

/// The instant every tick counts from. Set by the first read.
static EPOCH: OnceLock<Instant> = OnceLock::new();

/// A point in time, in nanoseconds since the worker's first clock read.
///
/// [`Tick::now`] is the only way to read one outside tests, and there is no
/// public subtraction: durations are computed inside this module only, by
/// the cursor, so they always land in a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(u64);

impl Tick {
    /// The worker's first clock read. Only an idle trace holds it.
    pub(super) const ZERO: Tick = Tick(0);

    /// Reads the clock.
    #[inline]
    pub fn now() -> Tick {
        let epoch = EPOCH.get_or_init(Instant::now);
        // `u64` nanoseconds cover 584 years of uptime.
        Tick(epoch.elapsed().as_nanos() as u64)
    }

    /// Nanoseconds since the worker's first clock read. Used to write a
    /// record's origin, which the analysis aligns with the wall clock through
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

/// Numbers a session's passes. Lives in the session's mux context.
#[derive(Debug, Default)]
pub struct PassCounter {
    last_id: u64,
}

impl PassCounter {
    /// Starts a pass, reading the clock for its entry.
    ///
    /// `epoll_return` is the `epoll_wait` return that reported the event
    /// this pass serves, `None` for a pass the timer wheel or a yield resumed.
    /// `after_yield` says the session yielded on its loop budget before this
    /// pass, so every wait it closes was the worker's doing, not a peer's.
    pub fn begin(&mut self, epoll_return: Option<Tick>, after_yield: bool) -> Pass {
        self.begin_at(Tick::now(), epoll_return, after_yield)
    }

    /// [`PassCounter::begin`] with an explicit entry tick, for tests that
    /// drive the cursor with arbitrary ticks.
    pub(super) fn begin_at(
        &mut self,
        entry: Tick,
        epoll_return: Option<Tick>,
        after_yield: bool,
    ) -> Pass {
        // Id 0 is "never touched" in `RequestTrace::last_pass`, so ids start
        // at 1 and never wrap in practice (2⁶⁴ passes).
        self.last_id = self.last_id.wrapping_add(1).max(1);
        // An `epoll_wait` return after the pass entry would make the
        // epoll-to-dispatch interval negative; it can't happen with a
        // monotonic clock, and the cursor clamps it anyway.
        let epoll_return = epoll_return.map(|tick| tick.min(entry));
        let pass = Pass {
            id: self.last_id,
            entry,
            epoll_return,
            after_yield,
        };
        debug_assert!(pass.id != 0, "pass ids start at 1");
        debug_assert!(
            pass.epoll_return.is_none_or(|tick| tick <= pass.entry),
            "a pass's epoll_wait return precedes its entry"
        );
        pass
    }
}

/// One pass of a session: one call of its outer `ready`, `timeout` or
/// `close` wrapper. Every mutation of a [`RequestTrace`](super::RequestTrace)
/// takes one, so a transition outside any pass can't be written.
#[derive(Debug)]
pub struct Pass {
    pub(super) id: u64,
    /// When the session was dispatched.
    pub(super) entry: Tick,
    /// The `epoll_wait` return that reported the event this pass serves.
    pub(super) epoll_return: Option<Tick>,
    /// The session yielded on its loop budget before this pass.
    pub(super) after_yield: bool,
}

impl Pass {
    /// Reads the clock. Hook sites call this once and pass the tick to the
    /// trace, which keeps the cursor testable with arbitrary ticks.
    #[inline]
    pub fn now(&self) -> Tick {
        Tick::now()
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
    fn pass_ids_increase_and_epoll_return_is_capped_at_entry() {
        let mut counter = PassCounter::default();
        let first = counter.begin_at(Tick::from_nanos(100), Some(Tick::from_nanos(90)), false);
        let second = counter.begin_at(Tick::from_nanos(200), Some(Tick::from_nanos(250)), true);
        assert_eq!((first.id, second.id), (1, 2));
        assert_eq!(first.epoll_return, Some(Tick::from_nanos(90)));
        assert_eq!(second.epoll_return, Some(Tick::from_nanos(200)));
        assert!(second.after_yield);
    }
}
