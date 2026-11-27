//! The latency trace's H1 marks, end to end (`doc/latency_trace.md` §2.1, T4).
//!
//! Each test runs a traced worker, drives a few requests through the sync mock
//! client and backend, stops the worker, and reads its dump. The assertions are
//! lower bounds and orderings, never exact durations: a sleep of 50 ms in the
//! test is at least 50 ms between two marks taken on either side of it,
//! whatever else the host does. The mock's `accept` and `receive` time out,
//! so their results are asserted: a timed-out step would otherwise break a
//! proof far from its cause.

use std::{fs, net::SocketAddr, path::PathBuf, thread, time::Duration};

use sozu_lib::latency::{Mark, RECORD_WORDS};

use crate::{
    http_utils::http_ok_response,
    mock::{client::Client, sync_backend::Backend as SyncBackend},
    port_registry::attach_reserved_http_listener,
    sozu::worker::Worker,
    tests::{configure_test_worker, tests::create_local_address},
};

/// One record of a dump: the request id and the marks, nanoseconds or 0.
struct Record {
    request_id: u128,
    marks: [u64; Mark::COUNT],
}

impl Record {
    fn at(&self, mark: Mark) -> u64 {
        self.marks[mark as usize]
    }

    fn is_complete(&self) -> bool {
        self.marks.iter().all(|&tick| tick != 0)
    }

    /// The marks are in the order of `Mark::ALL`, equal values allowed.
    fn is_in_order(&self) -> bool {
        self.marks.windows(2).all(|pair| pair[0] <= pair[1])
    }

    fn nanos_between(&self, from: Mark, to: Mark) -> u64 {
        self.at(to).saturating_sub(self.at(from))
    }
}

/// A traced worker with one cluster, one frontend and one sync backend.
struct Traced {
    worker: Worker,
    backend: SyncBackend,
    front_address: SocketAddr,
    dump: PathBuf,
    _dir: tempfile::TempDir,
}

fn traced_setup(name: &str) -> Traced {
    let front_address = create_local_address();
    let (config, mut listeners, state) = Worker::empty_config();
    attach_reserved_http_listener(&mut listeners, front_address);
    let dir = tempfile::tempdir().expect("a temporary directory");
    let dump = dir.path().join("latency.bin");
    let mut worker =
        Worker::start_new_worker_traced_owned(name, config, listeners, state, dump.clone());
    let backends = configure_test_worker(&mut worker, front_address, 1, false);
    let mut backend = SyncBackend::new("BACKEND_0", backends[0], http_ok_response("pong0"));
    backend.connect();
    Traced {
        worker,
        backend,
        front_address,
        dump,
        _dir: dir,
    }
}

/// Stops the worker, which writes its dump on the way out, and reads it.
fn stop_and_read(traced: Traced) -> Vec<Record> {
    let Traced {
        mut worker,
        dump,
        _dir,
        ..
    } = traced;
    worker.soft_stop();
    assert!(worker.wait_for_server_stop(), "the worker stops");
    let bytes = fs::read(&dump).expect("the worker wrote its dump");
    let newline = bytes
        .iter()
        .position(|&byte| byte == b'\n')
        .expect("a header line");
    let words: Vec<u64> = bytes[newline + 1..]
        .chunks_exact(8)
        .map(|chunk| u64::from_le_bytes(chunk.try_into().expect("8 bytes")))
        .collect();
    assert_eq!(words.len() % RECORD_WORDS, 0, "whole records only");
    words
        .chunks_exact(RECORD_WORDS)
        .map(|record| Record {
            request_id: u128::from(record[1]) << 64 | u128::from(record[2]),
            marks: record[3..].try_into().expect("the marks"),
        })
        .collect()
}

fn get(client_name: &str, front_address: SocketAddr) -> Client {
    Client::new(
        client_name,
        front_address,
        "GET /api HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
}

/// The response the client reads, within a deadline.
fn response(client: &mut Client) -> String {
    client
        .receive_response(Duration::from_secs(5))
        .expect("a response")
}

/// Two kept-alive requests on one client connection, the second on the
/// backend connection the first opened: each record is complete and in
/// order, each has its own request id, and the second request starts after
/// the first ended.
#[test]
fn kept_alive_requests_have_every_mark_in_order() {
    let mut traced = traced_setup("LATENCY-KEEPALIVE");
    let mut client = get("client", traced.front_address);
    client.connect();
    for _ in 0..2 {
        client.send();
        if !traced.backend.is_connected(0) {
            assert!(traced.backend.accept(0), "the backend accepts");
        }
        traced
            .backend
            .receive(0)
            .expect("the backend reads the request");
        traced.backend.send(0);
        assert!(response(&mut client).contains("200"));
    }
    client.disconnect();

    let records = stop_and_read(traced);
    assert_eq!(records.len(), 2, "one record per request");
    for record in &records {
        assert!(
            record.is_complete(),
            "every mark is set: {:?}",
            record.marks
        );
        assert!(
            record.is_in_order(),
            "the marks are in order: {:?}",
            record.marks
        );
    }
    assert_ne!(records[0].request_id, records[1].request_id);
    assert!(
        records[1].at(Mark::RequestEpoll) >= records[0].at(Mark::ResponseSent),
        "the second request starts after the first ended, with no stale mark"
    );
}

/// A backend that answers 50 ms after it read the request puts at least 50 ms
/// between `Connected` and `ResponseEpoll`. `Connected` is marked before the
/// request is written, so the bound is provable; `RequestSent` is read a little
/// after the write, and a preemption in between could shave the gap below 50 ms
/// in the `upstream` cells alone.
#[test]
fn a_slow_backend_lands_in_the_upstream_cells() {
    let mut traced = traced_setup("LATENCY-SLOW-BACKEND");
    let mut client = get("client", traced.front_address);
    client.connect();
    client.send();
    assert!(traced.backend.accept(0), "the backend accepts");
    traced
        .backend
        .receive(0)
        .expect("the backend reads the request");
    thread::sleep(Duration::from_millis(50));
    traced.backend.send(0);
    assert!(response(&mut client).contains("200"));
    client.disconnect();

    let records = stop_and_read(traced);
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert!(
        record.is_complete() && record.is_in_order(),
        "{:?}",
        record.marks
    );
    assert!(
        record.nanos_between(Mark::Connected, Mark::ResponseEpoll) >= 50_000_000,
        "{:?}",
        record.marks
    );
}

/// A request whose head arrives in two segments 200 ms apart puts at least
/// 50 ms between its first read's dispatch and its parsed headers: the
/// `receive/work` cell, which spans two passes here (doc §2.2). The test's
/// sleep starts at the first send, before the worker dispatches that read, so
/// only part of it is a provable bound; the 150 ms of slack is for a slow
/// wake-up under load.
#[test]
fn a_split_request_head_lands_in_receive_work() {
    let mut traced = traced_setup("LATENCY-SPLIT-HEAD");
    let mut client = Client::new("client", traced.front_address, "GET /api HTTP/1.1\r\nHo");
    client.connect();
    client.send();
    thread::sleep(Duration::from_millis(200));
    client.set_request("st: localhost\r\n\r\n");
    client.send();
    assert!(traced.backend.accept(0), "the backend accepts");
    traced
        .backend
        .receive(0)
        .expect("the backend reads the request");
    traced.backend.send(0);
    assert!(response(&mut client).contains("200"));
    client.disconnect();

    let records = stop_and_read(traced);
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert!(
        record.is_complete() && record.is_in_order(),
        "{:?}",
        record.marks
    );
    assert!(
        record.nanos_between(Mark::RequestDispatch, Mark::RequestHeaders) >= 50_000_000,
        "{:?}",
        record.marks
    );
}

/// A request that ends before any response: forwarded to the backend, then
/// the client leaves and the backend drops the connection. It still writes a
/// record, incomplete, so the analysis counts it instead of losing it (doc
/// §2.3). Sōzu's own answer to the dropped backend goes through the write
/// path's completion and may mark `ResponseSent`; what makes the record
/// incomplete is the missing response marks.
#[test]
fn a_request_that_ends_without_a_response_writes_an_incomplete_record() {
    let mut traced = traced_setup("LATENCY-ABORT");
    let mut client = get("client", traced.front_address);
    client.connect();
    client.send();
    assert!(traced.backend.accept(0), "the backend accepts");
    traced
        .backend
        .receive(0)
        .expect("the backend reads the request");
    client.disconnect();
    // Without this, Sōzu would wait for the response until `back_timeout`.
    traced.backend.close(0);
    // Give the worker a turn to see both ends leave before it stops.
    thread::sleep(Duration::from_millis(100));

    let records = stop_and_read(traced);
    assert_eq!(records.len(), 1, "the request is recorded");
    let record = &records[0];
    assert!(!record.is_complete(), "{:?}", record.marks);
    assert_ne!(record.at(Mark::RequestSent), 0, "{:?}", record.marks);
    assert_eq!(record.at(Mark::ResponseEpoll), 0, "{:?}", record.marks);
    assert_eq!(record.at(Mark::ResponseHeaders), 0, "{:?}", record.marks);
}
