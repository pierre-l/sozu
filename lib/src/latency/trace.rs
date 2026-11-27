//! The per-request cursor.
//!
//! A [`RequestTrace`] holds one cursor `(phase, since)` in one of three states
//! and the cells it has closed. Every transition closes the open interval at
//! a tick and opens the next one at the same tick, so the closed cells always
//! add up to `since − origin`, and a finished trace's cells to its total
//! (`doc/latency_trace.md` §2.1). Ticks from the past (an `epoll_wait`
//! return, a pass exit) are clamped to `since`, which keeps every cell
//! non-negative; each clamp is counted.
//!
//! Every method takes the [`Pass`] it runs in. A disabled pass makes it
//! return at once; a pass that is outside, stale, or used on an idle trace is
//! a misplaced hook, which fails a `debug_assert!` and is ignored in release.

use super::{
    CELLS, Flags, Kind, Outcome, PathFlag, Phase, cell_index,
    clock::{Pass, PassState, Tick},
};

/// What the cursor is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cursor {
    /// No request is traced.
    Idle,
    /// Inside a pass: accumulating `Work` for the current phase.
    Working,
    /// Between two passes. The wait is charged when the next pass touches
    /// the trace, to the side that started that pass.
    Waiting,
}

/// One request's latency trace. Lives in the request's `Stream` slot, and
/// keeps the previous request's end across [`RequestTrace::finish`] so a
/// kept-alive request's origin can't precede it.
#[derive(Debug)]
pub struct RequestTrace {
    cursor: Cursor,
    origin: Tick,
    since: Tick,
    phase: Phase,
    /// The id of the last pass that touched this trace; 0 for none.
    last_pass: u64,
    /// When the wait that the last touch closed began; bounds when the data
    /// that ended it arrived.
    wait_started: Tick,
    /// The id of the pass whose read was last added to `unseen_bound`.
    unseen_pass: u64,
    cells: [u64; CELLS],
    flags: Flags,
    clamps: u16,
    unseen_bound: u64,
    /// The end of the previous request traced in this slot.
    last_end: Tick,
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
            cursor: Cursor::Idle,
            origin: Tick::ZERO,
            since: Tick::ZERO,
            phase: Phase::Receive,
            last_pass: 0,
            wait_started: Tick::ZERO,
            unseen_pass: 0,
            cells: [0; CELLS],
            flags: Flags::NONE,
            clamps: 0,
            unseen_bound: 0,
            last_end: Tick::ZERO,
        }
    }

    /// Whether a request is being traced.
    pub fn is_open(&self) -> bool {
        self.cursor != Cursor::Idle
    }

    /// Opens the trace for a request whose first bytes this pass read. Its
    /// origin is the pass's `epoll_wait` return (its entry for an unprompted
    /// pass), clamped to the previous request's end in this slot; the
    /// interval from the origin to the dispatch is `Receive/Busy`.
    pub fn start(&mut self, pass: &Pass) {
        let origin = pass.epoll_return.unwrap_or(pass.entry);
        self.open_at(pass, origin);
        self.check_invariants();
    }

    /// Opens the trace for a request parsed from bytes pipelined behind the
    /// previous one, at `now`; it is flagged `PIPELINED`.
    pub fn start_pipelined(&mut self, pass: &Pass, now: Tick) {
        if self.open_at(pass, now) {
            self.flags.insert(Flags::PIPELINED);
            debug_assert!(self.flags.contains(Flags::PIPELINED));
        }
        self.check_invariants();
    }

    /// Brings the trace into `pass`, the first time a hook of that pass runs
    /// for it; idempotent within a pass.
    ///
    /// The wait since the previous pass's exit is closed at the pass's
    /// `epoll_wait` return and charged to the pass's side, or to `Busy` if the
    /// session yielded on its loop budget. The interval from the return to the
    /// dispatch is `Busy`. An unprompted pass (a timer) has no return, so its
    /// whole wait goes to its side.
    pub fn touch(&mut self, pass: &Pass) {
        if self.admits(pass) {
            self.touch_admitted(pass);
        }
        self.check_invariants();
    }

    /// Moves the trace to `phase` at `now` if `phase` is later than the
    /// current one. An earlier or equal phase is a no-op ("at least this
    /// phase"): that is what a connect retry or a replay produces. Touches the
    /// trace first.
    pub fn advance_to(&mut self, pass: &Pass, now: Tick, phase: Phase) {
        if self.admits(pass) {
            self.touch_admitted(pass);
            if phase > self.phase {
                self.close_as(now, Kind::Work);
                self.phase = phase;
            }
            debug_assert!(self.phase >= phase && self.cursor == Cursor::Working);
        }
        self.check_invariants();
    }

    /// Closes the trace's `Work` at the pass's exit, if this pass touched it.
    /// The outer wrappers call it for every trace of the session before they
    /// store [`Pass::outside`] back; a trace the pass didn't touch, or an
    /// idle one, is left alone.
    pub fn leave(&mut self, pass: &Pass, exit: Tick) {
        if pass.state == PassState::Active
            && self.cursor == Cursor::Working
            && self.last_pass == pass.id
        {
            self.close_as(exit, Kind::Work);
            self.cursor = Cursor::Waiting;
        }
        debug_assert!(self.last_pass != pass.id || self.cursor != Cursor::Working);
        self.check_invariants();
    }

    /// Adds this pass's unseen window to the request's `unseen_bound`: the
    /// data it read was reported at the pass's `epoll_wait` return and
    /// arrived no earlier than the previous return or the start of the wait
    /// it ended (`doc/latency_trace.md` §2.5). Once per pass; the trace must
    /// have been touched by it.
    pub fn note_unseen_read(&mut self, pass: &Pass) {
        if self.admits(pass) && self.unseen_pass != pass.id {
            debug_assert_eq!(
                self.last_pass, pass.id,
                "an unseen read is noted after the pass touched the trace"
            );
            if let Some(reported) = pass.epoll_return
                && self.last_pass == pass.id
            {
                let after = pass.previous_return.map_or(self.wait_started, |previous| {
                    previous.max(self.wait_started)
                });
                self.unseen_bound = self
                    .unseen_bound
                    .saturating_add(reported.saturating_since(after));
                self.unseen_pass = pass.id;
            }
        }
        self.check_invariants();
    }

    /// Records a connect retry or a replay on a fresh backend.
    pub fn note_retry(&mut self, pass: &Pass) {
        if self.admits(pass) {
            self.flags.insert(Flags::RETRIED);
        }
        self.check_invariants();
    }

    /// Sets a path flag.
    pub fn set_flag(&mut self, pass: &Pass, flag: PathFlag) {
        if self.admits(pass) {
            self.flags.insert(flag.flags());
        }
        self.check_invariants();
    }

    /// Ends the trace at `now` and returns it for recording, leaving the slot
    /// idle; `None` if no request was traced or the pass isn't active.
    ///
    /// If this pass hadn't touched the trace yet (a timeout, a close), the
    /// wait it was in is closed first, as [`RequestTrace::touch`] would.
    ///
    /// An idle trace is normal here: `generate_access_log` also runs for
    /// streams that were never traced, so it returns `None` without an
    /// assert.
    #[must_use = "a finished trace is recorded by handing it to a RecordBuffer"]
    pub fn finish(&mut self, pass: &Pass, now: Tick, outcome: Outcome) -> Option<Completed> {
        if pass.state == PassState::Active && self.cursor == Cursor::Idle {
            self.check_invariants();
            return None;
        }
        let completed = if self.admits(pass) {
            self.touch_admitted(pass);
            self.close_as(now, Kind::Work);
            let completed = Completed {
                origin: self.origin,
                end: self.since,
                cells: self.cells,
                flags: self.flags,
                outcome,
                unseen_bound: self.unseen_bound,
                clamps: self.clamps,
            };
            debug_assert_eq!(
                completed.cells.iter().sum::<u64>(),
                completed.total_nanos(),
                "a finished trace's cells add up to its total"
            );
            Some(completed)
        } else {
            None
        };
        if let Some(done) = &completed {
            self.reset(done.end);
        } else if pass.state != PassState::Disabled && self.is_open() {
            // A misplaced finish (outside a pass, or with a stale one): the
            // trace can't be closed correctly, so it is dropped rather than
            // left open for the next request to trip over.
            self.reset(self.last_end);
        }
        debug_assert!(completed.is_none() || !self.is_open());
        self.check_invariants();
        completed
    }

    /// Whether a hook given `pass` should act on this trace. A disabled pass
    /// is normal and silent; anything else that is refused is a misplaced
    /// hook.
    fn admits(&self, pass: &Pass) -> bool {
        match pass.state {
            PassState::Disabled => false,
            PassState::Outside => {
                debug_assert!(false, "a latency-trace hook ran outside any pass");
                false
            }
            PassState::Active if self.cursor == Cursor::Idle => {
                debug_assert!(false, "a latency-trace hook touched an idle trace");
                false
            }
            PassState::Active if pass.id < self.last_pass => {
                debug_assert!(false, "a latency-trace hook used a stale pass");
                false
            }
            PassState::Active => true,
        }
    }

    /// Opens the trace at `origin`; returns whether it opened.
    fn open_at(&mut self, pass: &Pass, origin: Tick) -> bool {
        match pass.state {
            PassState::Active => {}
            PassState::Disabled => return false,
            PassState::Outside => {
                debug_assert!(false, "a latency-trace hook ran outside any pass");
                return false;
            }
        }
        debug_assert!(
            self.cursor == Cursor::Idle,
            "a trace starts only from idle: the previous request was never finished"
        );
        let last_end = self.last_end;
        *self = Self::idle();
        self.last_end = last_end;
        let origin = if origin < last_end {
            self.note_clamp();
            last_end
        } else {
            origin
        };
        self.origin = origin;
        self.since = origin;
        self.wait_started = last_end;
        self.last_pass = pass.id;
        self.cursor = Cursor::Working;
        // A pipelined request is parsed after the dispatch, so its origin
        // follows the entry and it has no Busy interval.
        if origin < pass.entry {
            self.close_as(pass.entry, Kind::Busy);
        }
        debug_assert!(self.since >= self.origin && self.cursor == Cursor::Working);
        true
    }

    fn touch_admitted(&mut self, pass: &Pass) {
        if self.last_pass == pass.id {
            debug_assert_eq!(self.cursor, Cursor::Working, "a touched trace works");
            return;
        }
        debug_assert_eq!(
            self.cursor,
            Cursor::Waiting,
            "a trace touched by a new pass must have left the previous one"
        );
        let wait = if pass.after_yield {
            Kind::Busy
        } else {
            pass.side.kind()
        };
        let ready = pass.epoll_return.unwrap_or(pass.entry);
        self.wait_started = self.since;
        self.close_as(ready, wait);
        self.close_as(pass.entry, Kind::Busy);
        self.cursor = Cursor::Working;
        self.last_pass = pass.id;
        debug_assert!(self.since >= self.wait_started);
    }

    /// Closes the open interval at `tick` (clamped to `since`) into
    /// `(phase, kind)`, and moves `since` to it. The only writer of the cells.
    fn close_as(&mut self, tick: Tick, kind: Kind) {
        debug_assert!(self.cursor != Cursor::Idle, "an idle trace closes nothing");
        debug_assert!(kind != Kind::Asleep, "Asleep needs kernel timestamps (T6)");
        let tick = if tick < self.since {
            self.note_clamp();
            self.since
        } else {
            tick
        };
        debug_assert!(tick >= self.since);
        let index = cell_index(self.phase, kind);
        self.cells[index] = self.cells[index].saturating_add(tick.saturating_since(self.since));
        self.since = tick;
    }

    fn note_clamp(&mut self) {
        self.clamps = self.clamps.saturating_add(1);
        self.flags.insert(Flags::CLAMPED);
    }

    /// Back to idle, remembering `end` as the slot's last request end.
    fn reset(&mut self, end: Tick) {
        *self = Self::idle();
        self.last_end = end;
    }

    /// The cursor's invariants (`doc/testing.md`): an idle trace holds nothing
    /// but the previous end; an open one's closed cells add up to
    /// `since − origin`, with nothing in a phase it hasn't reached and nothing
    /// in `Asleep` before kernel timestamps exist.
    fn check_invariants(&self) {
        #[cfg(debug_assertions)]
        {
            if self.cursor == Cursor::Idle {
                let mut idle = Self::idle();
                idle.last_end = self.last_end;
                debug_assert!(
                    self.cells == idle.cells
                        && self.flags == idle.flags
                        && self.last_pass == 0
                        && self.unseen_bound == 0
                        && self.clamps == 0,
                    "an idle trace holds nothing but the previous end"
                );
                return;
            }
            debug_assert!(
                self.since >= self.origin,
                "the cursor never precedes the origin"
            );
            debug_assert!(
                self.origin >= self.last_end,
                "the origin follows the previous end"
            );
            debug_assert_ne!(self.last_pass, 0, "an open trace was opened by a pass");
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
            for phase in Phase::ALL {
                for kind in Kind::ALL {
                    let cell = self.cells[cell_index(phase, kind)];
                    debug_assert!(
                        phase <= self.phase || cell == 0,
                        "no time in a phase the trace hasn't reached"
                    );
                    debug_assert!(kind != Kind::Asleep || cell == 0, "no Asleep before T6");
                }
            }
        }
    }

    #[cfg(test)]
    fn cell(&self, phase: Phase, kind: Kind) -> u64 {
        self.cells[cell_index(phase, kind)]
    }
}

/// A finished trace, ready to be recorded. Only [`RequestTrace::finish`]
/// makes one and the record buffer takes it by value, so each trace is
/// recorded at most once. Its fields are read inside this module only.
#[must_use = "a finished trace is recorded by handing it to a RecordBuffer"]
#[derive(Debug)]
pub struct Completed {
    origin: Tick,
    end: Tick,
    cells: [u64; CELLS],
    flags: Flags,
    outcome: Outcome,
    unseen_bound: u64,
    clamps: u16,
}

impl Completed {
    pub(super) fn origin(&self) -> Tick {
        self.origin
    }

    /// The request's observed total, which its cells add up to.
    pub(super) fn total_nanos(&self) -> u64 {
        self.end.saturating_since(self.origin)
    }

    pub(super) fn cells(&self) -> &[u64; CELLS] {
        &self.cells
    }

    pub(super) fn flags(&self) -> Flags {
        self.flags
    }

    pub(super) fn outcome(&self) -> Outcome {
        self.outcome
    }

    pub(super) fn unseen_bound(&self) -> u64 {
        self.unseen_bound
    }

    /// How many ticks were clamped; the dump header reports the total.
    pub(super) fn clamps(&self) -> u16 {
        self.clamps
    }

    #[cfg(test)]
    fn cell(&self, phase: Phase, kind: Kind) -> u64 {
        self.cells[cell_index(phase, kind)]
    }
}

#[cfg(test)]
mod tests {
    use rand::{RngExt, SeedableRng, rngs::StdRng};

    use super::*;
    use crate::latency::{Side, clock::PassCounter};

    fn t(nanos: u64) -> Tick {
        Tick::from_nanos(nanos)
    }

    fn pass(passes: &mut PassCounter, entry: u64, epoll: Option<u64>, side: Side) -> Pass {
        passes.begin_at(t(entry), epoll.map(t), None, side)
    }

    /// A kept-alive request on a reused backend connection, S1's path, with
    /// every cell checked: one pass for the request, one for the response.
    #[test]
    fn a_kept_alive_request_splits_into_the_expected_cells() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();

        // Pass 1, woken by the client: epoll_wait returns at 100, dispatch at
        // 110; parsed, routed and sent.
        let first = pass(&mut passes, 110, Some(100), Side::Client);
        trace.start(&first);
        trace.advance_to(&first, t(130), Phase::Route);
        trace.advance_to(&first, t(135), Phase::Connect);
        trace.advance_to(&first, t(135), Phase::Send);
        trace.advance_to(&first, t(140), Phase::Upstream);
        trace.leave(&first, t(150));

        // Pass 2, woken by the backend: return at 400, dispatch at 420.
        let second = pass(&mut passes, 420, Some(400), Side::Backend);
        trace.advance_to(&second, t(430), Phase::ResponseHead);
        trace.advance_to(&second, t(440), Phase::Forward);
        let done = trace
            .finish(&second, t(450), Outcome::Proxied)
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
        assert_eq!(done.total_nanos(), 350);
        assert_eq!(done.cells().iter().sum::<u64>(), 350);
        assert_eq!(done.clamps(), 0);
        assert!(!trace.is_open());
        assert_eq!(trace.last_end, t(450), "the slot remembers the end");
    }

    #[test]
    fn an_earlier_phase_is_a_no_op() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = pass(&mut passes, 10, Some(10), Side::Client);
        trace.start(&pass);
        trace.advance_to(&pass, t(20), Phase::Upstream);
        let cells_before = trace.cells;
        let since_before = trace.since;

        trace.advance_to(&pass, t(30), Phase::Route);
        trace.advance_to(&pass, t(40), Phase::Upstream);

        assert_eq!(trace.phase, Phase::Upstream);
        assert_eq!(trace.cells, cells_before);
        assert_eq!(trace.since, since_before);
    }

    #[test]
    fn a_wait_after_a_budget_yield_is_busy() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = pass(&mut passes, 0, Some(0), Side::Client);
        trace.start(&first);
        trace.advance_to(&first, t(5), Phase::Forward);
        trace.leave(&first, t(10));

        passes.note_yield();
        let resumed = pass(&mut passes, 60, None, Side::Client);
        trace.touch(&resumed);

        assert_eq!(trace.cell(Phase::Forward, Kind::Busy), 50);
        assert_eq!(trace.cell(Phase::Forward, Kind::Client), 0);
    }

    /// A slow backend body: the waits are charged to the side that started
    /// each pass, whatever side the hook that ends the request is on.
    #[test]
    fn a_wait_is_charged_to_the_side_that_started_the_pass() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = pass(&mut passes, 0, Some(0), Side::Client);
        trace.start(&first);
        trace.advance_to(&first, t(10), Phase::Forward);
        trace.leave(&first, t(10));
        for round in 1..=3u64 {
            let body = pass(
                &mut passes,
                round * 1_000,
                Some(round * 1_000),
                Side::Backend,
            );
            trace.touch(&body);
            trace.leave(&body, t(round * 1_000 + 10));
        }
        let last = pass(&mut passes, 4_000, Some(4_000), Side::Backend);
        let done = trace
            .finish(&last, t(4_010), Outcome::Proxied)
            .expect("an open trace finishes");

        assert_eq!(done.cell(Phase::Forward, Kind::Backend), 990 * 4);
        assert_eq!(done.cell(Phase::Forward, Kind::Client), 0);
        assert_eq!(done.cells().iter().sum::<u64>(), done.total_nanos());
    }

    #[test]
    fn a_timer_pass_charges_the_whole_wait_to_its_side() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = pass(&mut passes, 0, Some(0), Side::Client);
        trace.start(&first);
        trace.advance_to(&first, t(5), Phase::Upstream);
        trace.leave(&first, t(10));

        // A backend timeout: no epoll_wait return, and the trace is finished
        // by a pass that hadn't touched it.
        let timer = pass(&mut passes, 1_000, None, Side::Backend);
        let done = trace
            .finish(&timer, t(1_002), Outcome::Answered)
            .expect("an open trace finishes");

        assert_eq!(done.cell(Phase::Upstream, Kind::Backend), 990);
        assert_eq!(done.cell(Phase::Upstream, Kind::Busy), 0);
        assert_eq!(done.cell(Phase::Upstream, Kind::Work), 5 + 2);
        assert_eq!(done.cells().iter().sum::<u64>(), done.total_nanos());
    }

    /// A request finished and the one pipelined behind it started in the
    /// same pass: the new origin is the parse tick, with no Busy interval.
    #[test]
    fn a_pipelined_request_starts_where_the_previous_one_ended() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = pass(&mut passes, 100, Some(90), Side::Backend);
        trace.start(&pass);
        let done = trace
            .finish(&pass, t(120), Outcome::Proxied)
            .expect("an open trace finishes");
        assert_eq!(done.total_nanos(), 30);

        trace.start_pipelined(&pass, t(130));
        assert!(trace.flags.contains(Flags::PIPELINED));
        assert_eq!(trace.origin, t(130));
        assert_eq!(trace.cell(Phase::Receive, Kind::Busy), 0);
        let next = trace
            .finish(&pass, t(150), Outcome::Proxied)
            .expect("an open trace finishes");
        assert_eq!(next.cell(Phase::Receive, Kind::Work), 20);
        assert!(next.flags().contains(Flags::PIPELINED));
    }

    #[test]
    fn every_backward_tick_is_clamped_and_counted() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        // A previous request in this slot ended at 100.
        let earlier = pass(&mut passes, 90, Some(90), Side::Client);
        trace.start(&earlier);
        let _ = trace.finish(&earlier, t(100), Outcome::Proxied);

        // The next request's epoll_wait return precedes that end: one clamp.
        let first = pass(&mut passes, 100, Some(50), Side::Client);
        trace.start(&first);
        trace.advance_to(&first, t(120), Phase::Route);
        // A tick before the cursor: a second clamp.
        trace.advance_to(&first, t(110), Phase::Connect);
        trace.leave(&first, t(130));
        // The same session dispatched twice in one turn: the second pass's
        // epoll_wait return precedes the first pass's exit, a third clamp.
        let second = pass(&mut passes, 140, Some(125), Side::Backend);
        trace.touch(&second);

        assert_eq!(trace.clamps, 3);
        assert!(trace.flags.contains(Flags::CLAMPED));
        assert_eq!(trace.cell(Phase::Connect, Kind::Backend), 0);
        assert_eq!(trace.cell(Phase::Connect, Kind::Busy), 10);
        assert_eq!(trace.cells.iter().sum::<u64>(), 140 - 100);
    }

    #[test]
    fn the_unseen_bound_starts_at_the_later_of_the_previous_return_and_the_wait() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = passes.begin_at(t(110), Some(t(100)), Some(t(40)), Side::Client);
        trace.start(&first);
        trace.note_unseen_read(&first);
        trace.note_unseen_read(&first);
        assert_eq!(trace.unseen_bound, 60, "100 − 40, counted once per pass");
        trace.leave(&first, t(150));

        // The wait began at 150, after the previous return (120).
        let second = passes.begin_at(t(320), Some(t(300)), Some(t(120)), Side::Backend);
        trace.touch(&second);
        trace.note_unseen_read(&second);
        assert_eq!(trace.unseen_bound, 60 + 150);
    }

    #[test]
    fn a_disabled_pass_changes_nothing_and_finishes_nothing() {
        let mut passes = PassCounter::default();
        let disabled = passes.begin(Side::Client);
        assert!(!disabled.is_active());
        let mut trace = RequestTrace::idle();
        trace.start(&disabled);
        trace.advance_to(&disabled, t(10), Phase::Forward);
        trace.note_retry(&disabled);
        trace.set_flag(&disabled, PathFlag::Interim);
        assert!(!trace.is_open());
        assert!(trace.finish(&disabled, t(20), Outcome::Proxied).is_none());
    }

    #[test]
    #[should_panic(expected = "outside any pass")]
    fn a_hook_between_passes_is_caught() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = pass(&mut passes, 0, Some(0), Side::Client);
        trace.start(&pass);
        trace.leave(&pass, t(10));
        let _ = trace.finish(&pass.outside(), t(1_000_000), Outcome::Proxied);
    }

    #[test]
    #[should_panic(expected = "stale pass")]
    fn a_stale_pass_is_caught() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let first = pass(&mut passes, 0, Some(0), Side::Client);
        trace.start(&first);
        trace.leave(&first, t(10));
        let second = pass(&mut passes, 20, Some(20), Side::Client);
        trace.touch(&second);
        trace.advance_to(&first, t(30), Phase::Route);
    }

    #[test]
    #[should_panic(expected = "idle trace")]
    fn a_hook_on_an_idle_trace_is_caught() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = pass(&mut passes, 0, Some(0), Side::Client);
        trace.set_flag(&pass, PathFlag::Interim);
    }

    #[test]
    fn finishing_an_idle_trace_records_nothing() {
        let mut passes = PassCounter::default();
        let mut trace = RequestTrace::idle();
        let pass = pass(&mut passes, 0, None, Side::Client);
        assert!(trace.finish(&pass, t(5), Outcome::Answered).is_none());
        assert!(!trace.is_open());
    }

    /// The clamps the next transitions should produce, computed from the
    /// cursor's position before them: an independent model of `close_as`.
    struct ClampModel {
        since: Tick,
    }

    impl ClampModel {
        fn close(&mut self, tick: Tick) -> u16 {
            if tick < self.since {
                1
            } else {
                self.since = tick;
                0
            }
        }

        fn touch(&mut self, trace: &RequestTrace, pass: &Pass) -> u16 {
            if trace.last_pass == pass.id {
                return 0;
            }
            self.close(pass.epoll_return.unwrap_or(pass.entry)) + self.close(pass.entry)
        }
    }

    /// Random requests driven pass by pass (begin, hooks, leave) with
    /// arbitrary ticks, backward ones included, through every public entry
    /// point. Each step's clamps match an independent model, the cells always
    /// add up to the cursor's position, and a finished trace's to its total.
    #[test]
    fn random_transitions_always_add_up() {
        let mut clamped_records = 0u32;
        for seed in 0..1_024u64 {
            let monotonic = seed % 2 == 0;
            let mut rng = StdRng::seed_from_u64(seed);
            let mut clock = 0u64;
            let mut tick = |rng: &mut StdRng| {
                if monotonic || rng.random_bool(0.7) {
                    clock += rng.random_range(0..1_000u64);
                    t(clock)
                } else {
                    t(clock.saturating_sub(rng.random_range(0..500u64)))
                }
            };
            let mut passes = PassCounter::default();
            let mut trace = RequestTrace::idle();
            let mut previous_end = Tick::ZERO;
            let mut pipelined_next = false;

            for _request in 0..rng.random_range(1..8) {
                let mut model = ClampModel { since: Tick::ZERO };
                let mut expected_clamps = 0u16;
                let epoll = tick(&mut rng);
                let entry = tick(&mut rng);
                let side = if rng.random_bool(0.5) {
                    Side::Client
                } else {
                    Side::Backend
                };
                let mut pass = passes.begin_at(entry, Some(epoll), Some(t(0)), side);
                if pipelined_next {
                    let now = tick(&mut rng);
                    trace.start_pipelined(&pass, now);
                    expected_clamps += u16::from(now < previous_end);
                    // An origin before the dispatch gets a Busy interval up
                    // to it, which never clamps.
                    model.since = now.max(previous_end).max(entry);
                } else {
                    let origin = epoll.min(entry);
                    trace.start(&pass);
                    expected_clamps += u16::from(origin < previous_end);
                    model.since = origin.max(previous_end).max(entry);
                }
                assert_eq!(trace.since, model.since, "seed {seed}: start");

                let passes_in_request = rng.random_range(1..5);
                for pass_index in 0..passes_in_request {
                    if pass_index > 0 {
                        let epoll = tick(&mut rng);
                        let entry = tick(&mut rng);
                        if rng.random_bool(0.2) {
                            passes.note_yield();
                        }
                        let side = if rng.random_bool(0.5) {
                            Side::Client
                        } else {
                            Side::Backend
                        };
                        let epoll = rng.random_bool(0.8).then_some(epoll);
                        pass = passes.begin_at(entry, epoll, epoll.map(|_| t(0)), side);
                    }
                    for _hook in 0..rng.random_range(0..6) {
                        match rng.random_range(0..5) {
                            0 => {
                                expected_clamps += model.touch(&trace, &pass);
                                trace.touch(&pass);
                            }
                            1 => {
                                expected_clamps += model.touch(&trace, &pass);
                                trace.touch(&pass);
                                trace.note_unseen_read(&pass);
                            }
                            2 => {
                                expected_clamps += model.touch(&trace, &pass);
                                trace.note_retry(&pass);
                                trace.touch(&pass);
                            }
                            _ => {
                                let phase = Phase::ALL[rng.random_range(0..Phase::COUNT)];
                                let now = tick(&mut rng);
                                expected_clamps += model.touch(&trace, &pass);
                                let advances = phase > trace.phase;
                                trace.advance_to(&pass, now, phase);
                                if advances {
                                    expected_clamps += model.close(now);
                                }
                            }
                        }
                        assert_eq!(trace.since, model.since, "seed {seed}: hook");
                    }
                    // The last pass sometimes finishes before it leaves, and
                    // sometimes leaves first and a later untouched pass
                    // finishes.
                    if pass_index + 1 == passes_in_request && rng.random_bool(0.5) {
                        break;
                    }
                    let exit = tick(&mut rng);
                    if trace.last_pass == pass.id {
                        expected_clamps += model.close(exit);
                    }
                    trace.leave(&pass, exit);
                    if pass_index + 1 == passes_in_request {
                        let entry = tick(&mut rng);
                        pass = passes.begin_at(entry, None, None, Side::Backend);
                    }
                }
                let now = tick(&mut rng);
                expected_clamps += model.touch(&trace, &pass);
                expected_clamps += model.close(now);
                let done = trace
                    .finish(&pass, now, Outcome::Proxied)
                    .expect("an open trace finishes");

                assert_eq!(done.clamps(), expected_clamps, "seed {seed}: clamp count");
                assert_eq!(
                    done.cells().iter().sum::<u64>(),
                    done.total_nanos(),
                    "seed {seed}: a finished trace's cells add up to its total"
                );
                assert!(done.origin() >= previous_end, "seed {seed}: origin clamped");
                if monotonic {
                    assert_eq!(done.clamps(), 0, "seed {seed}: monotonic ticks never clamp");
                }
                clamped_records += u32::from(done.clamps() > 0);
                previous_end = done.end;
                pipelined_next = rng.random_bool(0.3);
            }
        }
        assert!(
            clamped_records > 0,
            "the backward ticks of the odd seeds must exercise the clamp"
        );
    }
}
