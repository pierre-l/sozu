//! Per-request latency trace, behind the `latency-trace` feature.
//!
//! The design is `doc/latency_trace.md`; this module is its milestone T1. It
//! holds the cursor that splits one request's time inside a worker into
//! (phase, kind) cells that add up exactly to the request's total, the pass
//! token every transition takes, the per-worker turn state the event loop
//! feeds, and the fixed-size record buffer finished traces are appended to.
//! No protocol code calls it yet: the hooks arrive in milestone T4.
//!
//! The vocabulary ([`Phase`], [`Kind`], [`Side`], [`PathFlag`], [`Outcome`],
//! [`Flags`], [`RecordBufferError`]) is compiled in every build. The stateful
//! types ([`Tick`], [`Pass`], [`PassCounter`], [`RequestTrace`],
//! [`Completed`], [`RecordBuffer`]) and the turn functions have two
//! implementations with the same signatures: the real one with the feature,
//! and zero-sized no-ops without it, so a hook site needs no `cfg` of its own.
//! `tests::the_public_api_is_the_same_in_both_builds` calls every public item
//! and is compiled in both builds, so the two can't drift apart.
//!
//! A worker built with the feature traces only after [`set_enabled`]: until
//! then every pass is disabled and every hook returns at once.

#[cfg(feature = "latency-trace")]
mod clock;
#[cfg(not(feature = "latency-trace"))]
mod off;
#[cfg(feature = "latency-trace")]
mod record;
#[cfg(feature = "latency-trace")]
mod trace;

#[cfg(not(feature = "latency-trace"))]
pub use self::off::{
    Completed, Pass, PassCounter, RecordBuffer, RequestTrace, Tick, is_enabled,
    record_epoll_return, set_enabled,
};
#[cfg(feature = "latency-trace")]
pub use self::{
    clock::{Pass, PassCounter, Tick, is_enabled, record_epoll_return, set_enabled},
    record::{RECORD_WORDS, RecordBuffer},
    trace::{Completed, RequestTrace},
};

/// Where in a request the time is spent. Declaration order is the request's
/// order, and a trace's phase only moves forward (`RequestTrace::advance_to`
/// takes the maximum).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Phase {
    /// From the first request byte to the parsed request headers.
    Receive,
    /// Routing, authentication, the IP gate and header edits, until a backend
    /// is chosen.
    Route,
    /// Until the backend connection is usable; zero on a reused connection.
    Connect,
    /// Until the request is fully written to the backend socket.
    Send,
    /// Until the first response byte is read from the backend.
    Upstream,
    /// Until the response headers are parsed.
    ResponseHead,
    /// Until the last response byte is written to the client socket.
    Forward,
}

impl Phase {
    pub const COUNT: usize = 7;
    pub const ALL: [Phase; Phase::COUNT] = [
        Phase::Receive,
        Phase::Route,
        Phase::Connect,
        Phase::Send,
        Phase::Upstream,
        Phase::ResponseHead,
        Phase::Forward,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Phase::Receive => "receive",
            Phase::Route => "route",
            Phase::Connect => "connect",
            Phase::Send => "send",
            Phase::Upstream => "upstream",
            Phase::ResponseHead => "response_head",
            Phase::Forward => "forward",
        }
    }
}

/// Why time passes within a phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Kind {
    /// Inside a pass of this session.
    Work,
    /// The request could progress, but the worker runs something else.
    Busy,
    /// The request could progress, but the worker is still waking up. Only
    /// measurable with kernel receive timestamps (milestone T6), so always
    /// zero for now.
    Asleep,
    /// Waiting on the client.
    Client,
    /// Waiting on the backend.
    Backend,
}

impl Kind {
    pub const COUNT: usize = 5;
    pub const ALL: [Kind; Kind::COUNT] = [
        Kind::Work,
        Kind::Busy,
        Kind::Asleep,
        Kind::Client,
        Kind::Backend,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Kind::Work => "work",
            Kind::Busy => "busy",
            Kind::Asleep => "asleep",
            Kind::Client => "client",
            Kind::Backend => "backend",
        }
    }
}

/// The side whose event started a pass, decided once per pass by the
/// session's outer wrapper from the token it serves. A trace's wait before the
/// pass is charged to that side (`doc/latency_trace.md` §2.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Side {
    Client,
    Backend,
}

impl Side {
    /// The kind a wait on this side is charged to.
    pub const fn kind(self) -> Kind {
        match self {
            Side::Client => Kind::Client,
            Side::Backend => Kind::Backend,
        }
    }
}

/// The path flags a hook may set. `PIPELINED` and `RETRIED` have their own
/// entry points (`RequestTrace::start_pipelined`, `RequestTrace::note_retry`),
/// and `CLAMPED` and `SATURATED` are set by the trace itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PathFlag {
    /// A 1xx response came before the final one.
    Interim,
    /// The response started while the request body was still uploading.
    OverlappedBody,
}

impl PathFlag {
    pub const fn flags(self) -> Flags {
        match self {
            PathFlag::Interim => Flags::INTERIM,
            PathFlag::OverlappedBody => Flags::OVERLAPPED_BODY,
        }
    }
}

/// The number of (phase, kind) cells in a trace and a record.
pub const CELLS: usize = Phase::COUNT * Kind::COUNT;

/// The position of a (phase, kind) cell in a trace's cells and in a record.
/// Phase-major: the five kinds of `Receive` come first.
pub const fn cell_index(phase: Phase, kind: Kind) -> usize {
    phase as usize * Kind::COUNT + kind as usize
}

/// Every cell, in record order (`receive/work`, `receive/busy`, ...). The dump
/// header (milestone T3) carries their names so the analysis never hard-codes
/// the layout.
pub fn cell_names() -> impl Iterator<Item = (Phase, Kind)> {
    Phase::ALL
        .into_iter()
        .flat_map(|phase| Kind::ALL.into_iter().map(move |kind| (phase, kind)))
}

/// How a request ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Outcome {
    /// A complete backend response was delivered.
    Proxied,
    /// Sōzu answered itself (400, 404, 408, 503, ...).
    Answered,
    /// The client closed or reset before the response was delivered.
    ClientAborted,
    /// The backend closed or broke the protocol after the response started.
    BackendFailed,
    /// A 101: the trace ends when the 101 is written.
    Upgraded,
    /// A soft or hard stop, or an eviction, closed the session mid-request.
    Shutdown,
}

/// The flags a record carries alongside its outcome. The first four mark
/// paths whose time can land in unexpected cells, which the offline analysis
/// excludes from its main class (`doc/latency_trace.md` §2.5); the last two
/// say how the cells were computed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Flags(u16);

impl Flags {
    pub const NONE: Flags = Flags(0);
    /// Parsed from bytes pipelined behind the previous request.
    pub const PIPELINED: Flags = Flags(1 << 0);
    /// A 1xx response came before the final one.
    pub const INTERIM: Flags = Flags(1 << 1);
    /// A connect retry or a replay on a fresh backend happened.
    pub const RETRIED: Flags = Flags(1 << 2);
    /// The response started while the request body was still uploading.
    pub const OVERLAPPED_BODY: Flags = Flags(1 << 3);
    /// At least one retroactive tick was clamped.
    pub const CLAMPED: Flags = Flags(1 << 4);
    /// A cell or `unseen_bound` exceeded a record word (4.29 s) and was
    /// saturated.
    pub const SATURATED: Flags = Flags(1 << 5);

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn contains(self, other: Flags) -> bool {
        self.0 & other.0 == other.0
    }

    #[cfg_attr(not(feature = "latency-trace"), allow(dead_code))]
    pub(in crate::latency) fn insert(&mut self, other: Flags) {
        self.0 |= other.0;
    }
}

impl std::ops::BitOr for Flags {
    type Output = Flags;

    fn bitor(self, rhs: Flags) -> Flags {
        Flags(self.0 | rhs.0)
    }
}

/// Why a record buffer couldn't be allocated.
#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum RecordBufferError {
    #[error("a buffer of {records} latency-trace records does not fit in memory")]
    TooLarge { records: usize },
}

// Without the feature, the types a hook site embeds must add nothing to the
// structs that hold them. Alignment matters as much as size: a zero-length
// array of 8-byte words is zero-sized but 8-aligned, and would pad `Stream`.
#[cfg(not(feature = "latency-trace"))]
const _: () = {
    assert!(size_of::<RequestTrace>() == 0 && align_of::<RequestTrace>() == 1);
    assert!(size_of::<Tick>() == 0 && align_of::<Tick>() == 1);
    assert!(size_of::<Pass>() == 0 && align_of::<Pass>() == 1);
    assert!(size_of::<PassCounter>() == 0 && align_of::<PassCounter>() == 1);
    assert!(size_of::<Completed>() == 0 && align_of::<Completed>() == 1);
    assert!(size_of::<RecordBuffer>() == 0 && align_of::<RecordBuffer>() == 1);
};

#[cfg(test)]
mod tests {
    use rusty_ulid::Ulid;

    use super::*;

    #[test]
    fn cell_index_is_dense_and_follows_cell_names() {
        let indices: Vec<usize> = cell_names()
            .map(|(phase, kind)| cell_index(phase, kind))
            .collect();
        assert_eq!(indices, (0..CELLS).collect::<Vec<_>>());
        assert_eq!(cell_index(Phase::Receive, Kind::Work), 0);
        assert_eq!(cell_index(Phase::Forward, Kind::Backend), CELLS - 1);
    }

    #[test]
    fn phase_order_is_the_request_order() {
        let mut sorted = Phase::ALL;
        sorted.sort();
        assert_eq!(sorted, Phase::ALL);
        assert!(Phase::Receive < Phase::Forward);
    }

    #[test]
    fn path_flags_map_to_their_record_flags() {
        assert_eq!(PathFlag::Interim.flags(), Flags::INTERIM);
        assert_eq!(PathFlag::OverlappedBody.flags(), Flags::OVERLAPPED_BODY);
        assert!(!(Flags::PIPELINED | Flags::INTERIM).contains(Flags::CLAMPED));
    }

    /// Calls every public item of the module the way a hook site, the event
    /// loop or the dump would. It is compiled in both builds, so a signature
    /// that exists in only one of them fails to compile here. With tracing
    /// left disabled the run is inert in both builds.
    #[test]
    fn the_public_api_is_the_same_in_both_builds() {
        assert!(!is_enabled());
        record_epoll_return(Tick::now());
        let _: Tick = Tick::default();
        let _: u64 = Tick::now().as_nanos();

        let mut passes = PassCounter::default();
        passes.note_yield();
        let pass: Pass = passes.begin(Side::Client);
        let timer: Pass = passes.begin_unprompted(Side::Backend);
        assert!(!pass.is_active() && !timer.is_active());
        let _: Tick = pass.entry();
        let now: Tick = pass.now();
        let stored: Pass = pass.outside();
        let _ = (Pass::OUTSIDE, stored);

        let mut trace = RequestTrace::idle();
        trace.start(&pass);
        trace.start_pipelined(&pass, now);
        trace.touch(&pass);
        trace.advance_to(&pass, now, Phase::Forward);
        trace.note_unseen_read(&pass);
        trace.note_retry(&pass);
        trace.set_flag(&pass, PathFlag::Interim);
        trace.leave(&pass, now);
        assert!(!trace.is_open());
        let finished: Option<Completed> = trace.finish(&pass, now, Outcome::Proxied);
        assert!(finished.is_none());
        let _ = RequestTrace::default();

        let mut buffer = RecordBuffer::try_with_capacity(4).expect("a small buffer fits");
        if let Some(done) = finished {
            let _: bool = buffer.push(done, Ulid::from(1u128), Ulid::from(2u128));
        }
        let _: (usize, usize, u64, u64, bool) = (
            buffer.len(),
            buffer.capacity(),
            buffer.dropped(),
            buffer.clamps(),
            buffer.is_empty(),
        );
        let _: &[u32] = buffer.words();
        let mut bytes = Vec::new();
        buffer
            .write_to(&mut bytes)
            .expect("writing to a Vec succeeds");
        assert!(bytes.is_empty());
        buffer.clear();
        let _ = format!("{buffer:?}");
    }
}
