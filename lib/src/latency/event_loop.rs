//! The worker-loop accounting (`doc/latency_trace.md` §2.5).
//!
//! `Server::run` (`lib/src/server.rs`) tells the accounting which
//! [`Activity`] the loop enters at a few points of each turn; the time since
//! the previous point goes to the activity the loop was in. The totals split
//! the worker's wall time, and with the request count they split Sōzu's CPU
//! per request. Each turn's non-idle time also goes into one of 64
//! power-of-two buckets, so the analysis sees how long the worker stays busy
//! between two `epoll_wait` calls.

use std::cell::RefCell;

use super::Tick;

/// What the worker loop is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Activity {
    /// Blocked in `epoll_wait`.
    Idle,
    /// Serving the turn's events: sessions' passes, timers, yields resumed,
    /// remaining readiness, the command channel and the health checkers.
    Dispatch,
    /// The per-turn gauges and the metrics send.
    Metrics,
    /// Everything else: the accept queue, the zombie check, health polls,
    /// shutdown and closing sessions, the loop's own bookkeeping.
    Other,
}

impl Activity {
    pub const COUNT: usize = 4;
    pub const ALL: [Activity; Activity::COUNT] = [
        Activity::Idle,
        Activity::Dispatch,
        Activity::Metrics,
        Activity::Other,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Activity::Idle => "idle",
            Activity::Dispatch => "dispatch",
            Activity::Metrics => "metrics",
            Activity::Other => "other",
        }
    }
}

const _: () = {
    let mut index = 0;
    while index < Activity::COUNT {
        assert!(Activity::ALL[index] as usize == index);
        index += 1;
    }
};

/// Where the worker loop's wall time went. One per worker thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoopAccounting {
    /// The activity the loop is in, and since when; `None` before the first
    /// stamp.
    current: Option<(Activity, Tick)>,
    /// When the current turn's non-idle time began: the last `epoll_wait`
    /// return.
    busy_since: Option<Tick>,
    /// Nanoseconds per activity, indexed by `Activity as usize`.
    totals: [u64; Activity::COUNT],
    /// Turns completed: each entry into `Idle` after a busy stretch ends one.
    turns: u64,
    /// Turns by non-idle time: bucket `i` holds the turns whose non-idle time
    /// had `i` significant bits (bucket 0 is zero nanoseconds).
    busy_buckets: [u64; 64],
}

// By hand: `Default` stops at 32-element arrays.
impl Default for LoopAccounting {
    fn default() -> Self {
        LoopAccounting {
            current: None,
            busy_since: None,
            totals: [0; Activity::COUNT],
            turns: 0,
            busy_buckets: [0; 64],
        }
    }
}

impl LoopAccounting {
    /// The loop enters `activity` at `tick`. The time since the previous
    /// stamp goes to the activity the loop was in; an unset tick (a worker
    /// that doesn't record) is ignored.
    pub fn enter(&mut self, activity: Activity, tick: Tick) {
        if !tick.is_set() {
            return;
        }
        if let Some((previous, since)) = self.current {
            let total = &mut self.totals[previous as usize];
            *total = total.saturating_add(tick.as_nanos().saturating_sub(since.as_nanos()));
        }
        match activity {
            Activity::Idle => {
                if let Some(busy_since) = self.busy_since.take() {
                    let busy = tick.as_nanos().saturating_sub(busy_since.as_nanos());
                    let bucket = (u64::BITS - busy.leading_zeros()) as usize;
                    // A u64 has at most 64 significant bits; bucket 64 would
                    // need a 65th, so the last bucket also takes the largest.
                    self.busy_buckets[bucket.min(63)] += 1;
                    self.turns += 1;
                }
            }
            Activity::Dispatch if self.busy_since.is_none() => self.busy_since = Some(tick),
            _ => {}
        }
        self.current = Some((activity, tick));
        debug_assert!(self.current.is_some_and(|(current, _)| current == activity));
    }

    /// Nanoseconds spent in `activity`.
    pub fn total(&self, activity: Activity) -> u64 {
        self.totals[activity as usize]
    }

    /// Turns completed.
    pub fn turns(&self) -> u64 {
        self.turns
    }

    /// Turns by non-idle time, in power-of-two buckets.
    pub fn busy_buckets(&self) -> &[u64; 64] {
        &self.busy_buckets
    }

    /// Forgets everything measured, keeping the current activity so the next
    /// stamp still attributes its interval.
    pub fn clear(&mut self) {
        *self = LoopAccounting {
            current: self.current,
            busy_since: self.busy_since,
            ..LoopAccounting::default()
        };
    }
}

thread_local! {
    static LOOP: RefCell<LoopAccounting> = RefCell::new(LoopAccounting::default());
}

/// The loop of this worker enters `activity` at `tick`. A no-op on a worker
/// that doesn't record, whose ticks are unset.
pub fn enter_activity(activity: Activity, tick: Tick) {
    if tick.is_set() {
        LOOP.with_borrow_mut(|accounting| accounting.enter(activity, tick));
    }
}

/// Runs `f` on this worker's loop accounting; the dump (milestone T3) goes
/// through this.
pub fn with_loop_accounting<R>(f: impl FnOnce(&mut LoopAccounting) -> R) -> R {
    LOOP.with_borrow_mut(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(nanos: u64) -> Tick {
        Tick::from_nanos(nanos)
    }

    #[test]
    fn each_interval_goes_to_the_activity_the_loop_was_in() {
        let mut accounting = LoopAccounting::default();
        // Turn 1: idle 100, dispatch 30, other 5, metrics 10, other 2.
        accounting.enter(Activity::Idle, t(1_000));
        accounting.enter(Activity::Dispatch, t(1_100));
        accounting.enter(Activity::Other, t(1_130));
        accounting.enter(Activity::Metrics, t(1_135));
        accounting.enter(Activity::Other, t(1_145));
        // Turn 2 starts.
        accounting.enter(Activity::Idle, t(1_147));

        assert_eq!(accounting.total(Activity::Idle), 100);
        assert_eq!(accounting.total(Activity::Dispatch), 30);
        assert_eq!(accounting.total(Activity::Metrics), 10);
        assert_eq!(accounting.total(Activity::Other), 7);
        assert_eq!(accounting.turns(), 1);
        // 47 ns of non-idle time has 6 significant bits.
        assert_eq!(accounting.busy_buckets()[6], 1);
        assert_eq!(accounting.busy_buckets().iter().sum::<u64>(), 1);
    }

    #[test]
    fn unset_ticks_are_ignored() {
        let mut accounting = LoopAccounting::default();
        accounting.enter(Activity::Idle, Tick::UNSET);
        accounting.enter(Activity::Dispatch, Tick::UNSET);
        assert_eq!(accounting, LoopAccounting::default());
    }

    #[test]
    fn clearing_keeps_the_current_activity() {
        let mut accounting = LoopAccounting::default();
        accounting.enter(Activity::Idle, t(10));
        accounting.enter(Activity::Dispatch, t(20));
        accounting.clear();
        assert_eq!(accounting.total(Activity::Idle), 0);
        accounting.enter(Activity::Idle, t(50));
        assert_eq!(accounting.total(Activity::Dispatch), 30);
        assert_eq!(
            accounting.turns(),
            1,
            "the turn that spans the clear counts"
        );
    }

    #[test]
    fn a_turn_longer_than_any_bucket_lands_in_the_last() {
        let mut accounting = LoopAccounting::default();
        accounting.enter(Activity::Dispatch, t(1));
        accounting.enter(Activity::Idle, t(u64::MAX));
        assert_eq!(accounting.busy_buckets()[63], 1);
    }
}
