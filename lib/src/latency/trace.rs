//! The per-request cursor.
//!
//! A [`RequestTrace`] holds one cursor `(phase, kind, since)` and the cells it
//! has closed. Every transition closes the open cell at a tick and opens the
//! next one at the same tick, so the closed cells always add up to
//! `since − origin`, and a finished trace's cells to its total
//! (`doc/latency_trace.md` §2.1). Ticks from the past (an `epoll_wait`
//! return, a pass exit) are clamped to `since`, which keeps every cell
//! non-negative; each clamp is counted.

use super::{
    CELLS, Flags, Kind, Outcome, Phase, cell_index,
    clock::{Pass, Tick},
};

/// What the cursor is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cursor {
    /// Accumulating time into `(phase, kind)`.
    In(Kind),
    /// Between two passes. The wait's kind is decided when the next pass
    /// touches the trace, from what woke it.
    Waiting,
    /// The request is over (its last response byte is written); the time
    /// until the trace is finished is not request latency.
    Ended,
}

/// One request's latency trace. Lives in the request's `Stream` slot.
#[derive(Debug)]
pub struct RequestTrace {
    open: bool,
    origin: Tick,
    since: Tick,
    phase: Phase,
    cursor: Cursor,
    /// The id of the last pass that touched this trace; 0 for none.
    last_pass: u64,
    cells: [u64; CELLS],
    flags: Flags,
    clamps: u16,
    retries: u16,
    unseen_bound: u64,
}

impl Default for RequestTrace {
    fn default() -> Self {
        Self::idle()
    }
}

impl RequestTrace {
    /// A trace with no request in it.
    pub const fn idle() -> Self {
        RequestTrace {
            open: false,
            origin: Tick::ZERO,
            since: Tick::ZERO,
            phase: Phase::Receive,
            cursor: Cursor::Waiting,
            last_pass: 0,
            cells: [0; CELLS],
            flags: Flags::NONE,
            clamps: 0,
            retries: 0,
            unseen_bound: 0,
        }
    }

    /// Whether a request is being traced.
    pub fn is_open(&self) -> bool {
        self.open
    }

    /// Opens the trace for a new request.
    ///
    /// `origin` is when its first byte arrived (the `epoll_wait` return that
    /// reported it, or for a pipelined request the tick it is parsed at), and
    /// `not_before` the previous request's end on the same connection, which
    /// the origin is clamped to. The interval from the origin to the pass's
    /// dispatch is `Receive/Busy`; the trace is then in `Receive/Work`.
    pub fn start(&mut self, pass: &Pass, origin: Tick, not_before: Tick) {
        debug_assert!(
            !self.open,
            "a trace starts only from idle: the previous request was never finished"
        );
        *self = Self::idle();
        self.open = true;
        let origin = if origin < not_before {
            self.note_clamp();
            not_before
        } else {
            origin
        };
        self.origin = origin;
        self.since = origin;
        self.last_pass = pass.id;
        // A pipelined request is parsed after the dispatch, so its origin can
        // follow the entry: it has no Busy interval in this pass.
        if origin < pass.entry {
            self.close_as(pass.entry, Kind::Busy);
        }
        self.cursor = Cursor::In(Kind::Work);
        debug_assert!(self.open && self.cursor == Cursor::In(Kind::Work));
        self.check_invariants();
    }

    /// Brings the trace into `pass`, the first time a hook of that pass fires
    /// for it. Idempotent within a pass.
    ///
    /// The wait since the previous pass's exit is closed at the pass's
    /// `epoll_wait` return as `woke_by` (the side whose event started the
    /// pass: [`Kind::Client`] or [`Kind::Backend`]), or as [`Kind::Busy`] if
    /// the session yielded on its loop budget. The interval from the
    /// `epoll_wait` return to the dispatch is `Busy`. A timer pass has no
    /// `epoll_wait` return, so its whole wait is `woke_by`.
    pub fn touch(&mut self, pass: &Pass, woke_by: Kind) {
        if !self.open {
            debug_assert!(false, "a hook touched an idle trace");
            return;
        }
        if self.last_pass == pass.id || self.cursor == Cursor::Ended {
            return;
        }
        debug_assert!(
            woke_by.is_wait(),
            "a pass is woken by a wait kind, not Work"
        );
        debug_assert_eq!(
            self.cursor,
            Cursor::Waiting,
            "a trace touched by a new pass must have left the previous one"
        );
        let wait = if pass.after_yield {
            Kind::Busy
        } else if woke_by.is_wait() {
            woke_by
        } else {
            Kind::Backend
        };
        let ready = pass.epoll_return.unwrap_or(pass.entry);
        self.close_as(ready, wait);
        self.close_as(pass.entry, Kind::Busy);
        self.cursor = Cursor::In(Kind::Work);
        self.last_pass = pass.id;
        debug_assert!(self.since >= self.origin);
        self.check_invariants();
    }

    /// Moves the trace to `phase` at `now`, if `phase` is later than the
    /// current one; an earlier or equal phase is a no-op ("at least this
    /// phase"), which is what a connect retry or a replay produces. Touches
    /// the trace first (see [`RequestTrace::touch`]).
    pub fn advance_to(&mut self, pass: &Pass, now: Tick, phase: Phase, woke_by: Kind) {
        self.touch(pass, woke_by);
        if !self.open || self.cursor == Cursor::Ended || phase <= self.phase {
            return;
        }
        debug_assert_eq!(
            self.cursor,
            Cursor::In(Kind::Work),
            "a touched trace accumulates Work until the pass leaves"
        );
        self.close_as(now, Kind::Work);
        self.phase = phase;
        debug_assert!(self.phase == phase);
        self.check_invariants();
    }

    /// Closes the trace's `Work` at the pass's exit. The outer wrappers call
    /// this for every trace their pass touched; a trace this pass didn't
    /// touch is left alone.
    pub fn leave(&mut self, pass: &Pass, exit: Tick) {
        if !self.open || self.last_pass != pass.id || self.cursor != Cursor::In(Kind::Work) {
            return;
        }
        self.close_as(exit, Kind::Work);
        self.cursor = Cursor::Waiting;
        debug_assert!(self.cursor == Cursor::Waiting && self.since >= self.origin);
        self.check_invariants();
    }

    /// Stamps the request's end at `now`: its last response byte is written.
    /// Until the trace is finished, no more time is counted.
    pub fn mark_end(&mut self, pass: &Pass, now: Tick, woke_by: Kind) {
        self.touch(pass, woke_by);
        if !self.open || self.cursor == Cursor::Ended {
            return;
        }
        self.close_as(now, Kind::Work);
        self.cursor = Cursor::Ended;
        debug_assert!(self.cursor == Cursor::Ended);
        self.check_invariants();
    }

    /// Records a connect retry or a replay on a fresh backend.
    pub fn note_retry(&mut self) {
        self.retries = self.retries.saturating_add(1);
        self.flags.insert(Flags::RETRIED);
    }

    /// Sets a path flag (`PIPELINED`, `INTERIM`, `OVERLAPPED_BODY`).
    pub fn set_flag(&mut self, flag: Flags) {
        self.flags.insert(flag);
    }

    /// Adds an unseen window to the request's `unseen_bound`: data reported
    /// at `reported` arrived no earlier than `after`
    /// (`doc/latency_trace.md` §2.5).
    pub fn add_unseen(&mut self, after: Tick, reported: Tick) {
        self.unseen_bound = self
            .unseen_bound
            .saturating_add(reported.saturating_since(after));
    }

    /// Finishes the trace and returns it for recording, leaving the slot
    /// idle; `None` if no request was traced.
    ///
    /// A trace that wasn't ended is ended at `now`: an abort, a timeout or a
    /// close. If this pass hadn't touched it yet, the wait it was in is closed
    /// as `woke_by`, as [`RequestTrace::touch`] would.
    pub fn finish(
        &mut self,
        pass: &Pass,
        now: Tick,
        outcome: Outcome,
        woke_by: Kind,
    ) -> Option<Completed> {
        if !self.open {
            return None;
        }
        if self.cursor != Cursor::Ended {
            self.touch(pass, woke_by);
            self.close_as(now, Kind::Work);
            self.cursor = Cursor::Ended;
        }
        self.check_invariants();
        let completed = Completed {
            origin: self.origin,
            end: self.since,
            cells: self.cells,
            flags: self.flags,
            outcome,
            unseen_bound: self.unseen_bound,
            retries: self.retries,
            clamps: self.clamps,
        };
        *self = Self::idle();
        debug_assert!(!self.open, "a finished trace leaves its slot idle");
        debug_assert_eq!(
            completed.cells.iter().sum::<u64>(),
            completed.total_nanos(),
            "a finished trace's cells add up to its total"
        );
        Some(completed)
    }

    /// Closes the open interval at `tick` (clamped to `since`) into
    /// `(phase, kind)`, and moves `since` to it.
    fn close_as(&mut self, tick: Tick, kind: Kind) {
        let tick = if tick < self.since {
            self.note_clamp();
            self.since
        } else {
            tick
        };
        let index = cell_index(self.phase, kind);
        self.cells[index] = self.cells[index].saturating_add(tick.saturating_since(self.since));
        self.since = tick;
    }

    fn note_clamp(&mut self) {
        self.clamps = self.clamps.saturating_add(1);
        self.flags.insert(Flags::CLAMPED);
    }

    /// The cursor's invariants (`doc/testing.md`): the closed cells add up to
    /// `since − origin`, and an idle trace holds nothing.
    fn check_invariants(&self) {
        #[cfg(debug_assertions)]
        {
            if !self.open {
                debug_assert!(self.cells.iter().all(|&cell| cell == 0));
                debug_assert_eq!(self.last_pass, 0);
                return;
            }
            debug_assert!(
                self.since >= self.origin,
                "the cursor never precedes the origin"
            );
            debug_assert_ne!(self.last_pass, 0, "an open trace was started by a pass");
            debug_assert_eq!(
                self.cells.iter().sum::<u64>(),
                self.since.saturating_since(self.origin),
                "the closed cells add up to since − origin"
            );
            debug_assert_eq!(
                self.clamps > 0,
                self.flags.contains(Flags::CLAMPED),
                "the clamp count and the CLAMPED flag agree"
            );
        }
    }

    #[cfg(test)]
    fn cell(&self, phase: Phase, kind: Kind) -> u64 {
        self.cells[cell_index(phase, kind)]
    }
}

/// A finished trace, ready to be recorded. Only [`RequestTrace::finish`]
/// makes one, and the record buffer accepts nothing else.
#[must_use = "a finished trace is recorded by handing it to a RecordBuffer"]
#[derive(Clone, Debug)]
pub struct Completed {
    origin: Tick,
    end: Tick,
    cells: [u64; CELLS],
    flags: Flags,
    outcome: Outcome,
    unseen_bound: u64,
    retries: u16,
    clamps: u16,
}

impl Completed {
    pub fn origin(&self) -> Tick {
        self.origin
    }

    pub fn end(&self) -> Tick {
        self.end
    }

    /// The request's observed total, which its cells add up to.
    pub fn total_nanos(&self) -> u64 {
        self.end.saturating_since(self.origin)
    }

    /// Every cell, in record order ([`cell_index`]), in nanoseconds.
    pub fn cells(&self) -> &[u64; CELLS] {
        &self.cells
    }

    pub fn cell(&self, phase: Phase, kind: Kind) -> u64 {
        self.cells[cell_index(phase, kind)]
    }

    pub fn flags(&self) -> Flags {
        self.flags
    }

    pub fn outcome(&self) -> Outcome {
        self.outcome
    }

    pub fn unseen_bound(&self) -> u64 {
        self.unseen_bound
    }

    pub fn retries(&self) -> u16 {
        self.retries
    }

    pub fn clamps(&self) -> u16 {
        self.clamps
    }

    /// Whether the analysis reports this record in its main class: proxied,
    /// with no path flag (`doc/latency_trace.md` §2.5).
    pub fn is_main_class(&self) -> bool {
        self.outcome == Outcome::Proxied && !self.flags.intersects(Flags::EXCLUDING)
    }
}

#[cfg(test)]
mod tests {
    use rand::{RngExt, SeedableRng, rngs::StdRng};

    use super::*;
    use crate::latency::clock::PassCounter;

    fn t(nanos: u64) -> Tick {
        Tick::from_nanos(nanos)
    }

    /// A kept-alive request on a reused backend connection, S1's path, with
    /// every cell checked: two passes, one for the request and one for the
    /// response.
    #[test]
    fn a_kept_alive_request_splits_into_the_expected_cells() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();

        // Pass 1: the request arrives (epoll_wait returns at 100, the session
        // is dispatched at 110), is parsed, routed and sent.
        let first = passes.begin_at(t(110), Some(t(100)), false);
        trace.start(&first, t(100), t(0));
        trace.advance_to(&first, t(130), Phase::Route, Kind::Client);
        trace.advance_to(&first, t(135), Phase::Connect, Kind::Client);
        trace.advance_to(&first, t(135), Phase::Send, Kind::Backend);
        trace.advance_to(&first, t(140), Phase::Upstream, Kind::Backend);
        trace.leave(&first, t(150));

        // Pass 2: the response arrives (epoll_wait returns at 400, dispatch at
        // 420), is parsed and forwarded.
        let second = passes.begin_at(t(420), Some(t(400)), false);
        trace.advance_to(&second, t(430), Phase::ResponseHead, Kind::Backend);
        trace.advance_to(&second, t(440), Phase::Forward, Kind::Backend);
        trace.mark_end(&second, t(450), Kind::Client);
        let done = trace
            .finish(&second, t(470), Outcome::Proxied, Kind::Client)
            .expect("an open trace finishes");

        assert_eq!(done.cell(Phase::Receive, Kind::Busy), 10);
        assert_eq!(done.cell(Phase::Receive, Kind::Work), 20);
        assert_eq!(done.cell(Phase::Route, Kind::Work), 5);
        assert_eq!(done.cell(Phase::Connect, Kind::Work), 0);
        assert_eq!(done.cell(Phase::Send, Kind::Work), 5);
        assert_eq!(done.cell(Phase::Upstream, Kind::Work), 10 + 10);
        assert_eq!(done.cell(Phase::Upstream, Kind::Backend), 250);
        assert_eq!(done.cell(Phase::Upstream, Kind::Busy), 20);
        assert_eq!(done.cell(Phase::ResponseHead, Kind::Work), 10);
        assert_eq!(done.cell(Phase::Forward, Kind::Work), 10);
        // The 20 ns between the end and the finish are not request latency.
        assert_eq!(done.total_nanos(), 350);
        assert_eq!(done.cells().iter().sum::<u64>(), 350);
        assert_eq!(done.clamps(), 0);
        assert!(done.is_main_class());
        assert!(!trace.is_open());
    }

    #[test]
    fn an_earlier_phase_is_a_no_op() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = passes.begin_at(t(10), Some(t(10)), false);
        trace.start(&pass, t(10), t(0));
        trace.advance_to(&pass, t(20), Phase::Upstream, Kind::Client);
        let cells_before = trace.cells;
        let since_before = trace.since;

        trace.advance_to(&pass, t(30), Phase::Route, Kind::Client);
        trace.advance_to(&pass, t(40), Phase::Upstream, Kind::Client);

        assert_eq!(trace.phase, Phase::Upstream);
        assert_eq!(trace.cells, cells_before);
        assert_eq!(trace.since, since_before);
    }

    #[test]
    fn a_wait_after_a_budget_yield_is_busy() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = passes.begin_at(t(0), Some(t(0)), false);
        trace.start(&first, t(0), t(0));
        trace.advance_to(&first, t(5), Phase::Forward, Kind::Client);
        trace.leave(&first, t(10));

        let resumed = passes.begin_at(t(60), None, true);
        trace.touch(&resumed, Kind::Client);

        assert_eq!(trace.cell(Phase::Forward, Kind::Busy), 50);
        assert_eq!(trace.cell(Phase::Forward, Kind::Client), 0);
    }

    #[test]
    fn a_timer_pass_charges_the_whole_wait_to_what_woke_it() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = passes.begin_at(t(0), Some(t(0)), false);
        trace.start(&first, t(0), t(0));
        trace.advance_to(&first, t(5), Phase::Upstream, Kind::Client);
        trace.leave(&first, t(10));

        // A backend timeout: no epoll_wait return, the trace is finished
        // without having been touched by this pass.
        let timer = passes.begin_at(t(1_000), None, false);
        let done = trace
            .finish(&timer, t(1_002), Outcome::Answered, Kind::Backend)
            .expect("an open trace finishes");

        assert_eq!(done.cell(Phase::Upstream, Kind::Backend), 990);
        assert_eq!(done.cell(Phase::Upstream, Kind::Busy), 0);
        assert_eq!(done.cell(Phase::Upstream, Kind::Work), 5 + 2);
        assert_eq!(done.cells().iter().sum::<u64>(), done.total_nanos());
        assert!(!done.is_main_class());
    }

    #[test]
    fn a_pipelined_request_parsed_after_dispatch_has_no_busy_interval() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = passes.begin_at(t(100), Some(t(90)), false);
        trace.start(&pass, t(130), t(120));
        trace.set_flag(Flags::PIPELINED);

        assert_eq!(trace.cell(Phase::Receive, Kind::Busy), 0);
        assert_eq!(trace.origin, t(130));
        let done = trace
            .finish(&pass, t(150), Outcome::Proxied, Kind::Client)
            .expect("an open trace finishes");
        assert_eq!(done.cell(Phase::Receive, Kind::Work), 20);
        assert!(!done.is_main_class(), "a pipelined record is excluded");
    }

    #[test]
    fn every_backward_tick_is_clamped_and_counted() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = passes.begin_at(t(100), Some(t(100)), false);
        // The origin precedes the previous request's end: one clamp.
        trace.start(&first, t(50), t(100));
        trace.advance_to(&first, t(120), Phase::Route, Kind::Client);
        // A tick before the cursor: a second clamp.
        trace.advance_to(&first, t(110), Phase::Connect, Kind::Client);
        trace.leave(&first, t(130));
        // The same session dispatched twice in one turn: the second pass's
        // epoll_wait return precedes the first pass's exit, a third clamp.
        let second = passes.begin_at(t(140), Some(t(125)), false);
        trace.touch(&second, Kind::Backend);

        assert_eq!(trace.clamps, 3);
        assert!(trace.flags.contains(Flags::CLAMPED));
        assert_eq!(trace.cell(Phase::Connect, Kind::Backend), 0);
        assert_eq!(trace.cell(Phase::Connect, Kind::Busy), 10);
        assert_eq!(trace.cells.iter().sum::<u64>(), 140 - 100);
    }

    #[test]
    fn a_second_touch_in_the_same_pass_counts_nothing() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = passes.begin_at(t(0), Some(t(0)), false);
        trace.start(&first, t(0), t(0));
        trace.leave(&first, t(10));
        let second = passes.begin_at(t(30), Some(t(20)), false);
        trace.touch(&second, Kind::Client);
        let cells = trace.cells;
        trace.touch(&second, Kind::Backend);
        assert_eq!(trace.cells, cells);
        assert_eq!(trace.cell(Phase::Receive, Kind::Client), 10);
    }

    #[test]
    fn finishing_an_idle_trace_records_nothing() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = passes.begin_at(t(0), None, false);
        assert!(
            trace
                .finish(&pass, t(5), Outcome::Answered, Kind::Client)
                .is_none()
        );
    }

    /// Random requests driven through the API with arbitrary ticks,
    /// decreasing ones included: the cells always add up to the cursor's
    /// position, a finished trace's to its total, and a run whose ticks never
    /// go backwards clamps nothing.
    #[test]
    fn random_transitions_always_add_up() {
        let mut clamped_records = 0u32;
        for seed in 0..512u64 {
            let monotonic = seed % 2 == 0;
            let mut rng = StdRng::seed_from_u64(seed);
            let mut clock = 0u64;
            let mut tick = |rng: &mut StdRng| {
                if monotonic || rng.random_bool(0.7) {
                    clock += rng.random_range(0..1_000u64);
                    t(clock)
                } else {
                    // Up to 500 ns in the past.
                    t(clock.saturating_sub(rng.random_range(0..500u64)))
                }
            };
            let mut passes = PassCounter::default();
            let mut trace = RequestTrace::idle();
            let mut previous_end = t(0);

            for _request in 0..rng.random_range(1..8) {
                let epoll = tick(&mut rng);
                let entry = tick(&mut rng);
                let mut pass = passes.begin_at(entry, Some(epoll), false);
                let origin = tick(&mut rng);
                trace.start(&pass, origin, previous_end);
                for pass_index in 0..rng.random_range(1..5) {
                    if pass_index > 0 {
                        let epoll = tick(&mut rng);
                        let entry = tick(&mut rng);
                        let after_yield = rng.random_bool(0.2);
                        let epoll = rng.random_bool(0.8).then_some(epoll);
                        pass = passes.begin_at(entry, epoll, after_yield);
                    }
                    for _hook in 0..rng.random_range(0..6) {
                        let phase = Phase::ALL[rng.random_range(0..Phase::COUNT)];
                        let woke_by = if rng.random_bool(0.5) {
                            Kind::Client
                        } else {
                            Kind::Backend
                        };
                        let now = tick(&mut rng);
                        trace.advance_to(&pass, now, phase, woke_by);
                        assert_eq!(
                            trace.cells.iter().sum::<u64>(),
                            trace.since.saturating_since(trace.origin),
                            "seed {seed}: cells add up to the cursor's position"
                        );
                    }
                    if rng.random_bool(0.3) {
                        trace.note_retry();
                    }
                    let exit = tick(&mut rng);
                    trace.leave(&pass, exit);
                }
                if rng.random_bool(0.7) {
                    let now = tick(&mut rng);
                    trace.mark_end(&pass, now, Kind::Client);
                }
                let now = tick(&mut rng);
                let done = trace
                    .finish(&pass, now, Outcome::Proxied, Kind::Client)
                    .expect("an open trace finishes");
                assert_eq!(
                    done.cells().iter().sum::<u64>(),
                    done.total_nanos(),
                    "seed {seed}: a finished trace's cells add up to its total"
                );
                assert!(done.end() >= done.origin());
                assert!(done.origin() >= previous_end, "seed {seed}: origin clamped");
                if monotonic {
                    assert_eq!(done.clamps(), 0, "seed {seed}: monotonic ticks never clamp");
                }
                assert_eq!(done.clamps() > 0, done.flags().contains(Flags::CLAMPED));
                clamped_records += u32::from(done.clamps() > 0);
                previous_end = done.end();
            }
        }
        assert!(
            clamped_records > 0,
            "the backward ticks of the odd seeds must exercise the clamp"
        );
    }
}
