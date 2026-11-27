//! The buffer requests' marks are appended to.
//!
//! Each record is [`RECORD_WORDS`] `u64` words (`doc/latency_trace.md` §4):
//!
//! | Words | Field |
//! |---|---|
//! | 0 | session id, its low 64 bits |
//! | 1–2 | request id, most significant word first |
//! | 3–14 | the marks in [`Mark`] order, nanoseconds since the process's first clock read, 0 when unset |
//!
//! [`RecordBuffer::write_to`] writes the words little-endian.

use std::{fmt, hint::black_box, io};

use rusty_ulid::Ulid;

use super::{Mark, RequestTrace};

/// Words per record: the session id, the request id and the marks.
pub const RECORD_WORDS: usize = 3 + Mark::COUNT;

/// Why a record buffer couldn't be allocated.
#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum RecordBufferError {
    #[error("a buffer of {records} latency-trace records does not fit in memory")]
    TooLarge { records: usize },
}

/// A preallocated, prefaulted buffer of fixed-size records. It never grows:
/// when full, records are dropped and counted, so recording never allocates
/// or takes a page fault on the request path.
pub struct RecordBuffer {
    words: Box<[u64]>,
    len: usize,
    dropped: u64,
}

impl fmt::Debug for RecordBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordBuffer")
            .field("len", &self.len)
            .field("capacity", &self.capacity())
            .field("dropped", &self.dropped)
            .finish()
    }
}

impl RecordBuffer {
    /// Allocates room for `records` records and writes every word of it, so
    /// every page is faulted in before the first request. A zeroed allocation
    /// would not be faulted in; the written value goes through `black_box` so
    /// the compiler can't turn the fill back into one.
    pub fn try_with_capacity(records: usize) -> Result<Self, RecordBufferError> {
        let too_large = || RecordBufferError::TooLarge { records };
        let total = records.checked_mul(RECORD_WORDS).ok_or_else(too_large)?;
        let mut words = Vec::new();
        words.try_reserve_exact(total).map_err(|_| too_large())?;
        words.resize(total, black_box(0u64));
        Ok(RecordBuffer {
            words: words.into_boxed_slice(),
            len: 0,
            dropped: 0,
        })
    }

    /// Appends the request's record; returns `false` when the request was
    /// never traced (no record) or the buffer is full (a counted drop). Only
    /// `latency::record` calls it, which also resets the trace.
    pub(crate) fn push(
        &mut self,
        trace: &RequestTrace,
        session_id: Ulid,
        request_id: Ulid,
    ) -> bool {
        if !trace.is_started() {
            return false;
        }
        if self.len == self.capacity() {
            self.dropped = self.dropped.saturating_add(1);
            return false;
        }
        let start = self.len * RECORD_WORDS;
        let record = &mut self.words[start..start + RECORD_WORDS];
        let request_id = u128::from(request_id);
        record[0] = u128::from(session_id) as u64;
        record[1] = (request_id >> 64) as u64;
        record[2] = request_id as u64;
        for (word, tick) in record[3..].iter_mut().zip(trace.ticks()) {
            *word = tick.as_nanos();
        }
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

    /// Writes the records held, little-endian. The dump (milestone T3) wraps
    /// the file in a `BufWriter`.
    pub fn write_to(&self, out: &mut impl io::Write) -> io::Result<()> {
        for word in &self.words[..self.len * RECORD_WORDS] {
            out.write_all(&word.to_le_bytes())?;
        }
        Ok(())
    }

    /// Forgets every record and the drop count; the memory stays allocated
    /// and faulted in.
    pub fn clear(&mut self) {
        self.len = 0;
        self.dropped = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::latency::Tick;

    fn traced(first: u64) -> RequestTrace {
        let mut trace = RequestTrace::default();
        for (offset, mark) in Mark::ALL.into_iter().enumerate() {
            trace.mark(mark, Tick::from_nanos(first + offset as u64 * 10));
        }
        trace
    }

    fn buffer(records: usize) -> RecordBuffer {
        RecordBuffer::try_with_capacity(records).expect("a small buffer fits")
    }

    fn words(buffer: &RecordBuffer) -> Vec<u64> {
        let mut bytes = Vec::new();
        buffer
            .write_to(&mut bytes)
            .expect("writing to a Vec succeeds");
        bytes
            .chunks_exact(8)
            .map(|chunk| u64::from_le_bytes(chunk.try_into().expect("8 bytes")))
            .collect()
    }

    #[test]
    fn a_record_round_trips_its_fields() {
        let session = Ulid::from(0x0123_4567_89ab_cdef_0011_2233_4455_6677_u128);
        let request = Ulid::from(0xfedc_ba98_7654_3210_8899_aabb_ccdd_eeff_u128);
        let mut buffer = buffer(4);
        assert!(buffer.push(&traced(100), session, request));

        let record = words(&buffer);
        assert_eq!(record.len(), RECORD_WORDS);
        assert_eq!(
            record[0], 0x0011_2233_4455_6677,
            "the session id's low word"
        );
        assert_eq!(
            &record[1..3],
            &[0xfedc_ba98_7654_3210, 0x8899_aabb_ccdd_eeff]
        );
        let marks: Vec<u64> = (0..Mark::COUNT as u64).map(|i| 100 + i * 10).collect();
        assert_eq!(&record[3..], &marks[..]);
    }

    #[test]
    fn a_partial_trace_writes_zero_for_its_unset_marks() {
        let mut buffer = buffer(1);
        let ulid = Ulid::from(3u128);
        let mut trace = RequestTrace::default();
        trace.mark(Mark::RequestHeaders, Tick::from_nanos(70));
        assert!(buffer.push(&trace, ulid, ulid));

        let record = words(&buffer);
        for (index, mark) in Mark::ALL.into_iter().enumerate() {
            let expected = if mark == Mark::RequestHeaders { 70 } else { 0 };
            assert_eq!(record[3 + index], expected, "{mark:?}");
        }
    }

    #[test]
    fn an_untraced_request_writes_no_record() {
        let mut buffer = buffer(1);
        let ulid = Ulid::from(1u128);
        assert!(!buffer.push(&RequestTrace::default(), ulid, ulid));
        assert_eq!((buffer.len(), buffer.dropped()), (0, 0));
    }

    #[test]
    fn a_full_buffer_stops_recording_and_counts_drops() {
        let mut buffer = buffer(2);
        let ulid = Ulid::from(7u128);
        for first in [1, 2, 3, 4] {
            buffer.push(&traced(first), ulid, ulid);
        }
        assert_eq!((buffer.len(), buffer.dropped()), (2, 2));
        assert_eq!(words(&buffer).len(), 2 * RECORD_WORDS);

        buffer.clear();
        assert_eq!(
            (buffer.len(), buffer.dropped(), buffer.capacity()),
            (0, 0, 2)
        );
        assert!(buffer.push(&traced(5), ulid, ulid));
    }

    #[test]
    fn an_impossible_capacity_is_an_error_not_a_panic() {
        assert_eq!(
            RecordBuffer::try_with_capacity(usize::MAX).unwrap_err(),
            RecordBufferError::TooLarge {
                records: usize::MAX
            }
        );
        assert!(RecordBuffer::try_with_capacity(usize::MAX / RECORD_WORDS).is_err());
    }
}
