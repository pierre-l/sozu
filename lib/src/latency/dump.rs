//! The latency trace's settings and its dump (`doc/latency_trace.md` §4).
//!
//! A worker that traces installs its record buffer before its event loop
//! starts and writes one dump file after the loop returns: on a soft stop, a
//! hard stop, or the command channel closing. `lib` never reads the
//! environment: `begin_worker_process` (`bin/src/worker.rs`) passes the two
//! values to [`TraceSettings::parse`], and e2e workers, which are threads of
//! the test process, build their settings directly.
//!
//! The file is one JSON header line, then the records as little-endian `u64`
//! words (`lib/src/latency/record.rs`). It is written under a temporary name
//! and renamed, so a dump cut short by a kill shows up as a missing file, never
//! as a truncated one.

use std::{
    ffi::OsString,
    fmt::Write as _,
    fs::{self, File},
    io::{self, BufWriter, Write as _},
    path::{Path, PathBuf},
    time::SystemTime,
};

use super::{
    Activity, Mark, RECORD_WORDS, RecordBuffer, RecordBufferError, install, now, with_buffer,
    with_loop_accounting,
};

/// The dump format's version, in its header. Bumped when the layout changes.
pub const FORMAT_VERSION: u32 = 1;

/// Records a buffer holds when no capacity is given: a 70 s benchmark step at
/// about 40k req/s, roughly 360 MB.
pub const DEFAULT_CAPACITY: usize = 3_000_000;

/// The largest capacity accepted, roughly 1.9 GB. A fixed bound rather than
/// one derived from the host: with memory overcommit, a buffer too large for
/// the host is accepted and then fails while it is prefaulted.
pub const MAX_CAPACITY: usize = 16_000_000;

/// Why the latency trace couldn't be set up. Every one fails the worker's
/// start, so a traced run never silently runs untraced.
#[derive(thiserror::Error, Debug)]
pub enum TraceSettingsError {
    #[error("the latency-trace directory {dir:?} is not an existing directory")]
    NotADirectory { dir: PathBuf },
    #[error("the latency-trace capacity {value:?} is not a number of records")]
    BadCapacity { value: OsString },
    #[error("the latency-trace capacity {capacity} is not between 1 and {MAX_CAPACITY} records")]
    CapacityOutOfRange { capacity: usize },
    #[error("could not allocate the latency-trace buffer: {0}")]
    Buffer(#[from] RecordBufferError),
}

/// Where a worker dumps its trace, and how many records it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceSettings {
    pub dir: PathBuf,
    pub capacity: usize,
}

impl TraceSettings {
    /// Builds the settings from the values of `SOZU_LATENCY_TRACE_DIR` and
    /// `SOZU_LATENCY_TRACE_CAPACITY`. No directory (or an empty one) means the
    /// worker doesn't trace; no capacity means [`DEFAULT_CAPACITY`].
    pub fn parse(
        dir: Option<OsString>,
        capacity: Option<OsString>,
    ) -> Result<Option<Self>, TraceSettingsError> {
        let Some(dir) = dir.filter(|dir| !dir.is_empty()).map(PathBuf::from) else {
            return Ok(None);
        };
        if !dir.is_dir() {
            return Err(TraceSettingsError::NotADirectory { dir });
        }
        let capacity = match capacity {
            None => DEFAULT_CAPACITY,
            Some(value) => value
                .to_str()
                .and_then(|text| text.trim().parse::<usize>().ok())
                .ok_or(TraceSettingsError::BadCapacity { value })?,
        };
        if !(1..=MAX_CAPACITY).contains(&capacity) {
            return Err(TraceSettingsError::CapacityOutOfRange { capacity });
        }
        Ok(Some(TraceSettings { dir, capacity }))
    }

    /// Allocates and prefaults this worker's record buffer and installs it,
    /// which turns recording on. Call it on the worker's thread, before its
    /// event loop.
    pub fn install(&self) -> Result<(), TraceSettingsError> {
        install(RecordBuffer::try_with_capacity(self.capacity)?);
        Ok(())
    }

    /// The dump file of the worker process `pid`.
    pub fn dump_path(&self, pid: u32) -> PathBuf {
        self.dir.join(format!("latency-{pid}.bin"))
    }
}

/// Writes this worker's dump to `path`: the header line, then the records. It
/// is written to `path` with a `.tmp` extension first, then renamed. Call it
/// after the event loop returns, while the channel to the main process is
/// still open (the main process kills a worker whose channel closes).
pub fn write_dump(path: &Path) -> io::Result<()> {
    let header = with_buffer(|buffer| header_line(buffer))
        .ok_or_else(|| io::Error::other("no latency-trace buffer is installed"))?;
    let temporary = path.with_extension("tmp");
    let mut out = BufWriter::with_capacity(1 << 20, File::create(&temporary)?);
    out.write_all(header.as_bytes())?;
    with_buffer(|buffer| buffer.write_to(&mut out))
        .ok_or_else(|| io::Error::other("the latency-trace buffer was removed"))??;
    out.into_inner().map_err(io::IntoInnerError::into_error)?;
    fs::rename(&temporary, path)
}

/// The dump's header, as one JSON line. Every string in it is a fixed
/// identifier, so nothing needs escaping.
fn header_line(buffer: &RecordBuffer) -> String {
    let accounting = with_loop_accounting(|accounting| accounting.clone());
    // Adjacent reads, so the analysis can place ticks on the wall clock.
    let tick = now().as_nanos();
    let wall = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos() as u64);

    let names = |names: &mut dyn Iterator<Item = &'static str>| {
        names
            .map(|name| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(",")
    };
    let numbers = |numbers: &mut dyn Iterator<Item = u64>| {
        numbers
            .map(|number| number.to_string())
            .collect::<Vec<_>>()
            .join(",")
    };

    let mut line = String::new();
    // Writing to a `String` cannot fail.
    let _ = writeln!(
        line,
        "{{\"format\":{FORMAT_VERSION},\"record_words\":{RECORD_WORDS},\
         \"marks\":[{}],\"records\":{},\"dropped\":{},\
         \"activities\":[{}],\"loop_ns\":[{}],\"busy_buckets\":[{}],\
         \"tick_ns\":{tick},\"wall_ns\":{wall}}}",
        names(&mut Mark::ALL.iter().map(|mark| mark.name())),
        buffer.len(),
        buffer.dropped(),
        names(&mut Activity::ALL.iter().map(|activity| activity.name())),
        numbers(
            &mut Activity::ALL
                .iter()
                .map(|&activity| accounting.total(activity))
        ),
        numbers(&mut accounting.busy_buckets().iter().copied()),
    );
    debug_assert!(line.ends_with('\n') && !line[..line.len() - 1].contains('\n'));
    line
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;

    use rusty_ulid::Ulid;

    use super::*;
    use crate::latency::{RequestTrace, Tick, record, uninstall};

    fn some(value: &str) -> Option<OsString> {
        Some(OsStr::new(value).to_owned())
    }

    #[test]
    fn no_directory_means_no_trace() {
        assert_eq!(TraceSettings::parse(None, some("10")).unwrap(), None);
        assert_eq!(TraceSettings::parse(some(""), None).unwrap(), None);
    }

    #[test]
    fn a_directory_with_no_capacity_takes_the_default() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let settings = TraceSettings::parse(Some(dir.path().into()), None)
            .unwrap()
            .expect("a trace");
        assert_eq!(settings.capacity, DEFAULT_CAPACITY);
        assert_eq!(settings.dump_path(42), dir.path().join("latency-42.bin"));
    }

    #[test]
    fn bad_settings_fail_rather_than_run_untraced() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let missing = dir.path().join("missing");
        assert!(matches!(
            TraceSettings::parse(Some(missing.into()), None),
            Err(TraceSettingsError::NotADirectory { .. })
        ));
        for capacity in ["many", "-1", ""] {
            assert!(
                matches!(
                    TraceSettings::parse(Some(dir.path().into()), some(capacity)),
                    Err(TraceSettingsError::BadCapacity { .. })
                ),
                "{capacity:?}"
            );
        }
        for capacity in ["0", &(MAX_CAPACITY + 1).to_string()] {
            assert!(
                matches!(
                    TraceSettings::parse(Some(dir.path().into()), some(capacity)),
                    Err(TraceSettingsError::CapacityOutOfRange { .. })
                ),
                "{capacity:?}"
            );
        }
        assert_eq!(
            TraceSettings::parse(Some(dir.path().into()), some(" 12 "))
                .unwrap()
                .map(|settings| settings.capacity),
            Some(12)
        );
    }

    #[test]
    fn a_dump_is_a_header_line_then_the_records() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let settings = TraceSettings {
            dir: dir.path().into(),
            capacity: 1,
        };
        settings.install().expect("a one-record buffer");
        let ulid = Ulid::from(5u128);
        let mut trace = RequestTrace::default();
        trace.mark(Mark::RequestEpoll, Tick::from_nanos(100));
        assert!(record(&mut trace, ulid, ulid));
        trace.mark(Mark::RequestEpoll, Tick::from_nanos(200));
        assert!(!record(&mut trace, ulid, ulid), "the second is dropped");

        let path = settings.dump_path(7);
        write_dump(&path).expect("the dump is written");
        let _ = uninstall();

        let bytes = fs::read(&path).expect("the dump exists");
        assert!(
            !path.with_extension("tmp").exists(),
            "the temporary file is renamed"
        );
        let newline = bytes
            .iter()
            .position(|&b| b == b'\n')
            .expect("a header line");
        let header: serde_json::Value =
            serde_json::from_slice(&bytes[..newline]).expect("the header is JSON");
        assert_eq!(header["format"], FORMAT_VERSION);
        assert_eq!(header["record_words"], RECORD_WORDS);
        assert_eq!(header["records"], 1);
        assert_eq!(header["dropped"], 1);
        assert_eq!(header["marks"][1], "request_epoll");
        assert_eq!(header["marks"].as_array().map(Vec::len), Some(Mark::COUNT));
        assert_eq!(
            header["activities"].as_array().map(Vec::len),
            Some(Activity::COUNT)
        );
        assert_eq!(header["busy_buckets"].as_array().map(Vec::len), Some(64));
        assert!(header["tick_ns"].as_u64().is_some_and(|tick| tick > 0));
        assert!(header["wall_ns"].as_u64().is_some_and(|wall| wall > 0));

        let records = &bytes[newline + 1..];
        assert_eq!(
            records.len(),
            RECORD_WORDS * 8,
            "one record follows the header"
        );
        let request_epoll = &records[(3 + Mark::RequestEpoll as usize) * 8..][..8];
        assert_eq!(u64::from_le_bytes(request_epoll.try_into().unwrap()), 100);
    }

    #[test]
    fn dumping_without_a_buffer_is_an_error() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        assert!(write_dump(&dir.path().join("latency-1.bin")).is_err());
    }
}
