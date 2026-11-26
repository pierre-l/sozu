//! Per-request latency trace, behind the `latency-trace` feature.
//!
//! The design is `doc/latency_trace.md`; this module is its milestone T1. It
//! holds the cursor that splits one request's time inside a worker into
//! (phase, kind) cells that add up exactly to the request's total, the pass
//! token every mutation needs, and the fixed-size record buffer finished
//! traces are appended to. No protocol code calls it yet: the hooks arrive in
//! milestone T4.
//!
//! The vocabulary ([`Phase`], [`Kind`], [`Outcome`], [`Flags`]) is compiled in
//! every build. The stateful types ([`Tick`], [`Pass`], [`PassCounter`],
//! [`RequestTrace`], [`Completed`], [`RecordBuffer`]) have two
//! implementations with the same signatures: the real one with the feature,
//! and zero-sized no-ops without it, so a hook site needs no `cfg` of its own.
//! The const block at the bottom of this file proves the no-op versions add
//! nothing to the structs that will embed them.

#[cfg(feature = "latency-trace")]
mod clock;
#[cfg(not(feature = "latency-trace"))]
mod off;
#[cfg(feature = "latency-trace")]
mod record;
#[cfg(feature = "latency-trace")]
mod trace;

#[cfg(not(feature = "latency-trace"))]
pub use self::off::{Completed, Pass, PassCounter, RecordBuffer, RequestTrace, Tick};
#[cfg(feature = "latency-trace")]
pub use self::{
    clock::{Pass, PassCounter, Tick},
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
    /// measurable with kernel receive timestamps (milestone T6).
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

    /// A kind that can close a wait: anything but [`Kind::Work`].
    pub const fn is_wait(self) -> bool {
        !matches!(self, Kind::Work)
    }
}

/// The number of (phase, kind) cells in a trace and a record.
pub const CELLS: usize = Phase::COUNT * Kind::COUNT;

/// The position of a (phase, kind) cell in a trace's cells and in a record.
/// Phase-major: the five kinds of `Receive` come first.
pub const fn cell_index(phase: Phase, kind: Kind) -> usize {
    phase as usize * Kind::COUNT + kind as usize
}

/// The name of every cell, in record order (`receive/work`, `receive/busy`,
/// ...). The dump header (milestone T3) carries these so the analysis never
/// hard-codes the layout.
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

/// Flags a record carries alongside its outcome.
///
/// The first four mark paths whose time can land in unexpected cells; a
/// record carrying any of them is outside the main class the analysis reports
/// (`doc/latency_trace.md` §2.5). The last two say how the cells were
/// computed.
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
    /// The flags that put a record outside the main class.
    pub const EXCLUDING: Flags =
        Flags(Flags::PIPELINED.0 | Flags::INTERIM.0 | Flags::RETRIED.0 | Flags::OVERLAPPED_BODY.0);

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn from_bits(bits: u16) -> Flags {
        Flags(bits)
    }

    pub const fn contains(self, other: Flags) -> bool {
        self.0 & other.0 == other.0
    }

    pub const fn intersects(self, other: Flags) -> bool {
        self.0 & other.0 != 0
    }

    pub fn insert(&mut self, other: Flags) {
        self.0 |= other.0;
    }
}

impl std::ops::BitOr for Flags {
    type Output = Flags;

    fn bitor(self, rhs: Flags) -> Flags {
        Flags(self.0 | rhs.0)
    }
}

// Without the feature, the types a hook site embeds must add nothing to the
// structs that hold them. Alignment matters as much as size: a zero-length
// array of 8-byte words is zero-sized but 8-aligned, and would pad `Stream`.
#[cfg(not(feature = "latency-trace"))]
const _: () = {
    assert!(size_of::<RequestTrace>() == 0);
    assert!(align_of::<RequestTrace>() == 1);
    assert!(size_of::<Tick>() == 0);
    assert!(align_of::<Tick>() == 1);
    assert!(size_of::<Pass>() == 0);
    assert!(align_of::<Pass>() == 1);
    assert!(size_of::<PassCounter>() == 0);
    assert!(align_of::<PassCounter>() == 1);
};

#[cfg(test)]
mod tests {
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
    fn excluding_flags_are_the_four_path_flags() {
        assert!(Flags::EXCLUDING.contains(Flags::PIPELINED | Flags::INTERIM));
        assert!(Flags::EXCLUDING.contains(Flags::RETRIED | Flags::OVERLAPPED_BODY));
        assert!(!Flags::EXCLUDING.intersects(Flags::CLAMPED | Flags::SATURATED));
    }

    /// Without the feature the whole API is inert: a trace never opens and
    /// finishing it yields nothing to record.
    #[cfg(not(feature = "latency-trace"))]
    #[test]
    fn disabled_api_is_inert() {
        let mut counter = PassCounter::default();
        let pass = counter.begin(None, false);
        let now = pass.now();
        let mut trace = RequestTrace::idle();
        trace.start(&pass, now, now);
        trace.advance_to(&pass, now, Phase::Forward, Kind::Client);
        assert!(!trace.is_open());
        assert!(
            trace
                .finish(&pass, now, Outcome::Proxied, Kind::Client)
                .is_none()
        );
        let buffer = RecordBuffer::with_capacity(16);
        assert_eq!(buffer.len(), 0);
    }
}
