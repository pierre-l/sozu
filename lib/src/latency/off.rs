//! The trace's types in a build without `latency-trace`: zero-sized, with the
//! same signatures as the real ones and inlined no-op bodies, so hook sites
//! compile unchanged and cost nothing. The clock is never read. Each holds a
//! private `()` rather than being a unit struct, so it can't be built outside
//! this module and `T::default()` stays lint-free at hook sites.
//! `tests::the_public_api_is_the_same_in_both_builds` (`lib/src/latency/mod.rs`)
//! keeps these signatures in step with the real ones.

use std::io;

use rusty_ulid::Ulid;

use super::{Outcome, PathFlag, Phase, RecordBufferError, Side};

#[inline(always)]
pub fn set_enabled(_enabled: bool) {}

#[inline(always)]
pub fn is_enabled() -> bool {
    false
}

#[inline(always)]
pub fn record_epoll_return(_tick: Tick) {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(());

impl Tick {
    #[inline(always)]
    pub fn now() -> Tick {
        Tick(())
    }

    #[inline(always)]
    pub const fn as_nanos(self) -> u64 {
        0
    }
}

#[derive(Debug, Default)]
pub struct PassCounter(());

impl PassCounter {
    #[inline(always)]
    pub fn begin(&mut self, _side: Side) -> Pass {
        Pass(())
    }

    #[inline(always)]
    pub fn begin_unprompted(&mut self, _side: Side) -> Pass {
        Pass(())
    }

    #[inline(always)]
    pub fn note_yield(&mut self) {}
}

#[derive(Clone, Copy, Debug)]
pub struct Pass(());

impl Pass {
    pub const OUTSIDE: Pass = Pass(());

    #[inline(always)]
    pub fn outside(&self) -> Pass {
        Pass(())
    }

    #[inline(always)]
    pub fn is_active(&self) -> bool {
        false
    }

    #[inline(always)]
    pub fn now(&self) -> Tick {
        Tick(())
    }

    #[inline(always)]
    pub fn entry(&self) -> Tick {
        Tick(())
    }
}

#[derive(Debug, Default)]
pub struct RequestTrace(());

impl RequestTrace {
    #[inline(always)]
    pub const fn idle() -> Self {
        RequestTrace(())
    }

    #[inline(always)]
    pub fn is_open(&self) -> bool {
        false
    }

    #[inline(always)]
    pub fn start(&mut self, _pass: &Pass) {}

    #[inline(always)]
    pub fn start_pipelined(&mut self, _pass: &Pass, _now: Tick) {}

    #[inline(always)]
    pub fn touch(&mut self, _pass: &Pass) {}

    #[inline(always)]
    pub fn advance_to(&mut self, _pass: &Pass, _now: Tick, _phase: Phase) {}

    #[inline(always)]
    pub fn leave(&mut self, _pass: &Pass, _exit: Tick) {}

    #[inline(always)]
    pub fn note_unseen_read(&mut self, _pass: &Pass) {}

    #[inline(always)]
    pub fn note_retry(&mut self, _pass: &Pass) {}

    #[inline(always)]
    pub fn set_flag(&mut self, _pass: &Pass, _flag: PathFlag) {}

    #[must_use = "a finished trace is recorded by handing it to a RecordBuffer"]
    #[inline(always)]
    pub fn finish(&mut self, _pass: &Pass, _now: Tick, _outcome: Outcome) -> Option<Completed> {
        None
    }
}

#[must_use = "a finished trace is recorded by handing it to a RecordBuffer"]
#[derive(Debug)]
pub struct Completed(());

#[derive(Debug)]
pub struct RecordBuffer(());

impl RecordBuffer {
    #[inline(always)]
    pub fn try_with_capacity(_records: usize) -> Result<Self, RecordBufferError> {
        Ok(RecordBuffer(()))
    }

    #[inline(always)]
    pub fn push(&mut self, _done: Completed, _session_id: Ulid, _request_id: Ulid) -> bool {
        false
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        0
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        true
    }

    #[inline(always)]
    pub fn capacity(&self) -> usize {
        0
    }

    #[inline(always)]
    pub fn dropped(&self) -> u64 {
        0
    }

    #[inline(always)]
    pub fn clamps(&self) -> u64 {
        0
    }

    #[inline(always)]
    pub fn words(&self) -> &[u32] {
        &[]
    }

    #[inline(always)]
    pub fn write_to(&self, _out: &mut impl io::Write) -> io::Result<()> {
        Ok(())
    }

    #[inline(always)]
    pub fn clear(&mut self) {}
}
