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

/// What the worker loop is doing, in the order a turn goes through them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Activity {
    /// Blocked in `epoll_wait`, including the call's own CPU.
    Idle,
    /// Serving the turn's events: sessions' passes, timers, yields resumed,
    /// remaining readiness, the command channel and the health checkers.
    Dispatch,
    /// Everything else: the accept queue, the zombie check, health polls,
    /// shutdown and closing sessions, the loop's own bookkeeping.
    Other,
    /// The per-turn gauges and the metrics send.
    Metrics,
}

impl Activity {
    pub const COUNT: usize = 4;
    pub const ALL: [Activity; Activity::COUNT] = [
        Activity::Idle,
        Activity::Dispatch,
        Activity::Other,
        Activity::Metrics,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Activity::Idle => "idle",
            Activity::Dispatch => "dispatch",
            Activity::Other => "other",
            Activity::Metrics => "metrics",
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
///
/// It is never cleared in place: the dump takes it and leaves a fresh one
/// (`with_loop_accounting(std::mem::take)`), so the interval the dump runs in,
/// and the rest of that turn, count nowhere rather than in the next window.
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
    /// Turns by non-idle time: bucket `i` holds the turns whose non-idle time
    /// was in `[2^i, 2^(i+1))` nanoseconds; bucket 0 also holds 0.
    busy_buckets: [u64; 64],
}

impl Default for LoopAccounting {
    fn default() -> Self {
        Self::new()
    }
}

impl LoopAccounting {
    // A `const fn`, not `Default`: `Default` stops at 32-element arrays, and
    // the thread-local is `const`-initialised.
    const fn new() -> Self {
        LoopAccounting {
            current: None,
            busy_since: None,
            totals: [0; Activity::COUNT],
            busy_buckets: [0; 64],
        }
    }

    /// The loop enters `activity` at `tick`; the time since the previous
    /// stamp goes to the activity the loop was in. A turn ends at each entry
    /// into `Idle` after a `Dispatch`.
    fn enter(&mut self, activity: Activity, tick: Tick) {
        debug_assert!(tick.is_set(), "enter_activity filters unset ticks");
        if let Some((previous, since)) = self.current {
            debug_assert!(since <= tick, "the loop's stamps come in order");
            let total = &mut self.totals[previous as usize];
            *total = total.saturating_add(tick.as_nanos().saturating_sub(since.as_nanos()));
        }
        match activity {
            Activity::Idle => {
                if let Some(busy_since) = self.busy_since.take() {
                    let busy = tick.as_nanos().saturating_sub(busy_since.as_nanos());
                    self.busy_buckets[busy.max(1).ilog2() as usize] += 1;
                }
            }
            Activity::Dispatch => {
                self.busy_since.get_or_insert(tick);
            }
            Activity::Other | Activity::Metrics => {}
        }
        self.current = Some((activity, tick));
    }

    /// Nanoseconds spent in `activity`.
    pub fn total(&self, activity: Activity) -> u64 {
        self.totals[activity as usize]
    }

    /// Turns completed.
    pub fn turns(&self) -> u64 {
        self.busy_buckets.iter().sum()
    }

    /// Turns by non-idle time, in power-of-two buckets (see the field).
    pub fn busy_buckets(&self) -> &[u64; 64] {
        &self.busy_buckets
    }
}

thread_local! {
    static LOOP: RefCell<LoopAccounting> = const { RefCell::new(LoopAccounting::new()) };
}

/// The loop of this worker enters `activity` at `tick`. A no-op on a worker
/// that doesn't record, whose ticks are unset.
pub fn enter_activity(activity: Activity, tick: Tick) {
    if tick.is_set() {
        LOOP.with_borrow_mut(|accounting| accounting.enter(activity, tick));
    }
}

/// Runs `f` on this worker's loop accounting. The dump (milestone T3) takes
/// it with `with_loop_accounting(std::mem::take)`.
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
        // Turn 2: idle 3, then 200 ns of dispatch.
        accounting.enter(Activity::Idle, t(1_147));
        accounting.enter(Activity::Dispatch, t(1_150));
        accounting.enter(Activity::Idle, t(1_350));

        assert_eq!(accounting.total(Activity::Idle), 103);
        assert_eq!(accounting.total(Activity::Dispatch), 230);
        assert_eq!(accounting.total(Activity::Metrics), 10);
        assert_eq!(accounting.total(Activity::Other), 7);
        assert_eq!(accounting.turns(), 2);
        // 47 ns falls in [32, 64), bucket 5; 200 ns in [128, 256), bucket 7.
        assert_eq!(accounting.busy_buckets()[5], 1);
        assert_eq!(accounting.busy_buckets()[7], 1);
    }

    /// The `continue` after a failed `epoll_wait` enters `Idle` again without
    /// a `Dispatch`: no turn is counted, and the time stays `Idle`.
    #[test]
    fn idle_after_idle_counts_no_turn() {
        let mut accounting = LoopAccounting::default();
        accounting.enter(Activity::Idle, t(10));
        accounting.enter(Activity::Idle, t(25));
        accounting.enter(Activity::Idle, t(40));
        assert_eq!(accounting.total(Activity::Idle), 30);
        assert_eq!(accounting.turns(), 0);
    }

    #[test]
    fn a_turn_longer_than_any_bucket_lands_in_the_last() {
        let mut accounting = LoopAccounting::default();
        accounting.enter(Activity::Dispatch, t(1));
        accounting.enter(Activity::Idle, t(u64::MAX));
        assert_eq!(accounting.busy_buckets()[63], 1);
    }

    /// The thread-local path `Server::run` uses: unset ticks are ignored, and
    /// taking the accounting leaves a fresh one, so the interval the take
    /// runs in counts nowhere.
    #[test]
    fn the_thread_local_ignores_unset_ticks_and_restarts_when_taken() {
        enter_activity(Activity::Idle, Tick::UNSET);
        assert_eq!(with_loop_accounting(|a| a.clone()), LoopAccounting::new());

        enter_activity(Activity::Idle, t(100));
        enter_activity(Activity::Dispatch, t(150));
        let taken = with_loop_accounting(std::mem::take);
        assert_eq!(taken.total(Activity::Idle), 50);

        enter_activity(Activity::Idle, t(900));
        let after = with_loop_accounting(|a| a.clone());
        assert_eq!(
            after.total(Activity::Dispatch),
            0,
            "the take's interval counts nowhere"
        );
        assert_eq!(after.turns(), 0, "the turn the take ran in counts nowhere");
    }
}
