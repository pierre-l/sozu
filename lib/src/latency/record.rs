//! The record buffer finished traces are appended to.
//!
//! Each record is [`RECORD_WORDS`] `u32` words, one word size throughout so
//! the offline analysis can split a dump into columns with Python's `array`
//! module (`doc/latency_trace.md` §4):
//!
//! | Words | Field |
//! |---|---|
//! | 0–1 | origin tick, nanoseconds since the worker's first clock read (low, then high half) |
//! | 2 | `unseen_bound`, nanoseconds |
//! | 3 | outcome (bits 0–7) and flags (bits 8–23) |
//! | 4 | session id, its low 32 bits |
//! | 5–8 | request id, most significant word first |
//! | 9–43 | the 7 × 5 cells in [`cell_index`](super::cell_index) order, nanoseconds |
//!
//! A cell or `unseen_bound` above `u32::MAX` nanoseconds (4.29 s) is
//! saturated and the record gets [`Flags::SATURATED`].

use std::hint::black_box;

use rusty_ulid::Ulid;

use super::{CELLS, Flags, trace::Completed};

/// Words per record: 9 header words and the cells.
pub const RECORD_WORDS: usize = 9 + CELLS;

const _: () = assert!(
    RECORD_WORDS == 44,
    "the record layout of doc/latency_trace.md"
);

/// Words per 4 KiB page, the stride of the prefault loop.
const PAGE_WORDS: usize = 4096 / size_of::<u32>();

/// A preallocated, prefaulted buffer of fixed-size records.
///
/// It never grows: when full, records are dropped and counted, so a traced
/// run never allocates or takes a page fault on the request path.
pub struct RecordBuffer {
    words: Box<[u32]>,
    len: usize,
    dropped: u64,
}

impl RecordBuffer {
    /// Allocates room for `records` records and touches every page of it.
    ///
    /// A zeroed allocation is not faulted in, so each page gets one write.
    /// The written value goes through `black_box` because the allocator
    /// already zeroed the memory, and the compiler may otherwise drop a store
    /// of zero into it. The caller (the dump configuration, milestone T3)
    /// bounds `records`; a capacity whose size overflows `usize` is an
    /// internal invariant violation.
    pub fn with_capacity(records: usize) -> Self {
        let total = records
            .checked_mul(RECORD_WORDS)
            .expect("the record buffer's capacity is bounded by its configuration");
        let mut words = vec![0u32; total].into_boxed_slice();
        for index in (0..total).step_by(PAGE_WORDS) {
            words[index] = black_box(0);
        }
        let buffer = RecordBuffer {
            words,
            len: 0,
            dropped: 0,
        };
        debug_assert_eq!(buffer.capacity(), records);
        debug_assert!(buffer.is_empty());
        buffer
    }

    /// Appends one record; returns `false` and counts a drop when full.
    pub fn push(&mut self, done: &Completed, session_id: Ulid, request_id: Ulid) -> bool {
        if self.len == self.capacity() {
            self.dropped = self.dropped.saturating_add(1);
            return false;
        }
        let start = self.len * RECORD_WORDS;
        let record = &mut self.words[start..start + RECORD_WORDS];
        let mut flags = done.flags();
        let origin = done.origin().as_nanos();
        record[0] = origin as u32;
        record[1] = (origin >> 32) as u32;
        record[2] = saturate(done.unseen_bound(), &mut flags);
        record[4] = u128::from(session_id) as u32;
        let request_id = u128::from(request_id);
        record[5] = (request_id >> 96) as u32;
        record[6] = (request_id >> 64) as u32;
        record[7] = (request_id >> 32) as u32;
        record[8] = request_id as u32;
        for (word, &cell) in record[9..].iter_mut().zip(done.cells()) {
            *word = saturate(cell, &mut flags);
        }
        // Last, so it carries the SATURATED flag the cells may have set.
        record[3] = done.outcome() as u32 | u32::from(flags.bits()) << 8;
        self.len += 1;
        debug_assert!(self.len <= self.capacity());
        true
    }

    /// The number of records held.
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The number of records the buffer can hold.
    pub fn capacity(&self) -> usize {
        self.words.len() / RECORD_WORDS
    }

    /// Records dropped because the buffer was full.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// The records held, as words.
    pub fn words(&self) -> &[u32] {
        &self.words[..self.len * RECORD_WORDS]
    }

    /// Forgets every record and the drop count. The memory stays allocated
    /// and faulted in; the next records overwrite it.
    pub fn clear(&mut self) {
        self.len = 0;
        self.dropped = 0;
    }
}

/// Converts nanoseconds to a record word, saturating at `u32::MAX`.
fn saturate(nanos: u64, flags: &mut Flags) -> u32 {
    u32::try_from(nanos).unwrap_or_else(|_| {
        flags.insert(Flags::SATURATED);
        u32::MAX
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::latency::{
        Kind, Outcome, Phase, cell_index,
        clock::{PassCounter, Tick},
        trace::RequestTrace,
    };

    fn finished(work_nanos: u64, flag: Flags) -> Completed {
        let mut passes = PassCounter::default();
        let pass = passes.begin_at(Tick::from_nanos(1_000), Some(Tick::from_nanos(900)), false);
        let mut trace = RequestTrace::idle();
        trace.start(&pass, Tick::from_nanos(900), Tick::from_nanos(0));
        trace.set_flag(flag);
        trace.add_unseen(Tick::from_nanos(850), Tick::from_nanos(900));
        trace
            .finish(
                &pass,
                Tick::from_nanos(1_000 + work_nanos),
                Outcome::BackendFailed,
                Kind::Backend,
            )
            .expect("an open trace finishes")
    }

    #[test]
    fn a_record_round_trips_its_fields() {
        let session = Ulid::from(0x0123_4567_89ab_cdef_0011_2233_4455_6677_u128);
        let request = Ulid::from(0xfedc_ba98_7654_3210_8899_aabb_ccdd_eeff_u128);
        let mut buffer = RecordBuffer::with_capacity(4);
        assert!(buffer.push(&finished(250, Flags::INTERIM), session, request));

        let record = buffer.words();
        assert_eq!(record.len(), RECORD_WORDS);
        let origin = u64::from(record[0]) | u64::from(record[1]) << 32;
        assert_eq!(origin, 900);
        assert_eq!(record[2], 50, "unseen_bound");
        assert_eq!(record[3] & 0xff, Outcome::BackendFailed as u32);
        assert_eq!(record[3] >> 8, u32::from(Flags::INTERIM.bits()));
        assert_eq!(record[4], 0x4455_6677, "the session id's low word");
        assert_eq!(
            &record[5..9],
            &[0xfedc_ba98, 0x7654_3210, 0x8899_aabb, 0xccdd_eeff]
        );
        let cells = &record[9..];
        assert_eq!(cells[cell_index(Phase::Receive, Kind::Busy)], 100);
        assert_eq!(cells[cell_index(Phase::Receive, Kind::Work)], 250);
        assert_eq!(cells.iter().map(|&w| u64::from(w)).sum::<u64>(), 350);
    }

    #[test]
    fn a_cell_over_four_seconds_saturates_and_is_flagged() {
        let mut buffer = RecordBuffer::with_capacity(1);
        let ulid = Ulid::from(1u128);
        assert!(buffer.push(&finished(5_000_000_000, Flags::NONE), ulid, ulid));
        let record = buffer.words();
        assert_eq!(record[9 + cell_index(Phase::Receive, Kind::Work)], u32::MAX);
        let flags = Flags::from_bits((record[3] >> 8) as u16);
        assert!(flags.contains(Flags::SATURATED));
    }

    #[test]
    fn a_full_buffer_stops_recording_and_counts_drops() {
        let mut buffer = RecordBuffer::with_capacity(2);
        let ulid = Ulid::from(7u128);
        assert!(buffer.push(&finished(1, Flags::NONE), ulid, ulid));
        assert!(buffer.push(&finished(2, Flags::NONE), ulid, ulid));
        assert!(!buffer.push(&finished(3, Flags::NONE), ulid, ulid));
        assert!(!buffer.push(&finished(4, Flags::NONE), ulid, ulid));
        assert_eq!((buffer.len(), buffer.dropped()), (2, 2));
        assert_eq!(buffer.words().len(), 2 * RECORD_WORDS);

        buffer.clear();
        assert_eq!(
            (buffer.len(), buffer.dropped(), buffer.capacity()),
            (0, 0, 2)
        );
        assert!(buffer.push(&finished(5, Flags::NONE), ulid, ulid));
    }

    #[test]
    fn a_zero_capacity_buffer_drops_everything() {
        let mut buffer = RecordBuffer::with_capacity(0);
        let ulid = Ulid::from(9u128);
        assert!(!buffer.push(&finished(1, Flags::NONE), ulid, ulid));
        assert_eq!(buffer.dropped(), 1);
        assert!(buffer.words().is_empty());
    }
}
