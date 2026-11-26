//! The trace's types in a build without `latency-trace`: zero-sized, with the
//! same signatures as the real ones and inlined no-op bodies, so hook sites
//! compile unchanged and cost nothing. The clock is never read. Each holds a
//! private `()` rather than being a unit struct, so it can't be built outside
//! this module and `T::default()` stays lint-free at hook sites.

use rusty_ulid::Ulid;

use super::{Flags, Kind, Outcome, Phase};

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
    pub fn begin(&mut self, _epoll_return: Option<Tick>, _after_yield: bool) -> Pass {
        Pass(())
    }
}

#[derive(Debug)]
pub struct Pass(());

impl Pass {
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
    pub fn start(&mut self, _pass: &Pass, _origin: Tick, _not_before: Tick) {}

    #[inline(always)]
    pub fn touch(&mut self, _pass: &Pass, _woke_by: Kind) {}

    #[inline(always)]
    pub fn advance_to(&mut self, _pass: &Pass, _now: Tick, _phase: Phase, _woke_by: Kind) {}

    #[inline(always)]
    pub fn leave(&mut self, _pass: &Pass, _exit: Tick) {}

    #[inline(always)]
    pub fn mark_end(&mut self, _pass: &Pass, _now: Tick, _woke_by: Kind) {}

    #[inline(always)]
    pub fn note_retry(&mut self) {}

    #[inline(always)]
    pub fn set_flag(&mut self, _flag: Flags) {}

    #[inline(always)]
    pub fn add_unseen(&mut self, _after: Tick, _reported: Tick) {}

    #[inline(always)]
    pub fn finish(
        &mut self,
        _pass: &Pass,
        _now: Tick,
        _outcome: Outcome,
        _woke_by: Kind,
    ) -> Option<Completed> {
        None
    }
}

#[derive(Clone, Debug)]
pub struct Completed(());

#[derive(Debug, Default)]
pub struct RecordBuffer(());

impl RecordBuffer {
    #[inline(always)]
    pub fn with_capacity(_records: usize) -> Self {
        RecordBuffer(())
    }

    #[inline(always)]
    pub fn push(&mut self, _done: &Completed, _session_id: Ulid, _request_id: Ulid) -> bool {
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
    pub fn words(&self) -> &[u32] {
        &[]
    }

    #[inline(always)]
    pub fn clear(&mut self) {}
}
