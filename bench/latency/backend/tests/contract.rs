//! The backend's response contract, checked over real sockets: status,
//! headers, `Content-Length`, body size, keep-alive and error handling.

use std::{
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    num::NonZeroUsize,
    process::{Child, Command, Stdio},
    thread,
    time::Duration,
};

use latency_backend::{Server, http::MAX_HEAD_LEN, response::ENDPOINTS};

/// The endpoints the benchmark relies on, stated independently of
/// [`ENDPOINTS`] so that changing the table is a visible contract change.
const EXPECTED_ENDPOINTS: [(&str, usize); 4] = [
    ("/0b", 0),
    ("/1kib", 1024),
    ("/100kib", 102_400),
    ("/1mib", 1_048_576),
];

const TIMEOUT: Duration = Duration::from_secs(10);

/// Starts an in-process server on a free loopback port.
fn start(threads: usize) -> SocketAddr {
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        NonZeroUsize::new(threads).unwrap(),
    )
    .expect("bind a free port");
    let addr = server.local_addr();
    thread::spawn(move || server.run());
    addr
}

#[derive(Debug)]
struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn content_length(&self) -> usize {
        self.header("Content-Length")
            .expect("Content-Length is always sent")
            .parse()
            .expect("Content-Length is a number")
    }
}

/// A test client that reads exactly one response at a time, however the
/// bytes are split into segments.
struct Client {
    stream: TcpStream,
    input: Vec<u8>,
}

impl Client {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect_timeout(&addr, TIMEOUT).expect("connect");
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        Self {
            stream,
            input: Vec::new(),
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("send");
    }

    fn get(&mut self, path: &str) -> Response {
        self.send(format!("GET {path} HTTP/1.1\r\nHost: backend\r\n\r\n").as_bytes());
        self.response(false)
    }

    /// Reads more input; false at end of stream.
    fn fill(&mut self) -> bool {
        let mut chunk = [0; 64 * 1024];
        let n = self.stream.read(&mut chunk).expect("read");
        self.input.extend_from_slice(&chunk[..n]);
        n > 0
    }

    /// Reads one response. `head_only` is for the answer to a HEAD, whose
    /// `Content-Length` announces a body that is not sent.
    fn response(&mut self, head_only: bool) -> Response {
        let head_len = loop {
            if let Some(at) = self.input.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            assert!(self.fill(), "connection closed inside a response head");
        };
        let head = String::from_utf8(self.input[..head_len - 4].to_vec()).expect("ASCII head");
        let mut lines = head.split("\r\n");
        let status_line = lines.next().unwrap();
        let status = status_line
            .strip_prefix("HTTP/1.1 ")
            .and_then(|rest| rest.get(..3))
            .and_then(|code| code.parse().ok())
            .unwrap_or_else(|| panic!("bad status line {status_line:?}"));
        let headers = lines
            .map(|line| {
                let (name, value) = line.split_once(": ").expect("name: value");
                (name.to_owned(), value.to_owned())
            })
            .collect();
        self.input.drain(..head_len);
        let mut response = Response {
            status,
            headers,
            body: Vec::new(),
        };
        let body_len = if head_only {
            0
        } else {
            response.content_length()
        };
        while self.input.len() < body_len {
            assert!(self.fill(), "connection closed inside a response body");
        }
        response.body = self.input.drain(..body_len).collect();
        response
    }

    /// Asserts the server closed the connection and sent nothing more.
    fn expect_eof(&mut self) {
        assert!(!self.fill(), "expected end of stream");
        assert!(self.input.is_empty(), "unexpected bytes {:?}", self.input);
    }

    /// Asserts the server sent nothing more and keeps the connection open.
    fn expect_open(&mut self) {
        self.stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut byte = [0];
        match self.stream.read(&mut byte) {
            Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            other => panic!("expected an idle open connection, got {other:?}"),
        }
        self.stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        assert!(self.input.is_empty(), "unexpected bytes {:?}", self.input);
    }
}

fn assert_ok(response: &Response, body_len: usize, connection: &str) {
    assert_eq!(response.status, 200);
    let expected = [
        ("Server", "latency-backend".to_owned()),
        ("Content-Type", "application/octet-stream".to_owned()),
        ("Content-Length", body_len.to_string()),
        ("Connection", connection.to_owned()),
    ];
    let got: Vec<_> = response
        .headers
        .iter()
        .map(|(n, v)| (n.as_str(), v.clone()))
        .collect();
    assert_eq!(got, expected, "the fixed header set, in order");
    assert_eq!(response.body.len(), body_len);
}

fn assert_empty(response: &Response, status: u16, connection: &str) {
    assert_eq!(response.status, status);
    assert_eq!(response.content_length(), 0);
    assert_eq!(response.header("Connection"), Some(connection));
    assert!(response.body.is_empty());
}

#[test]
fn endpoint_table_matches_the_plan() {
    assert_eq!(ENDPOINTS, EXPECTED_ENDPOINTS);
}

#[test]
fn each_endpoint_returns_its_body() {
    let addr = start(2);
    for (path, body_len) in EXPECTED_ENDPOINTS {
        let response = Client::connect(addr).get(path);
        assert_ok(&response, body_len, "keep-alive");
    }
}

#[test]
fn keep_alive_serves_many_requests_on_one_connection() {
    let addr = start(2);
    let mut client = Client::connect(addr);
    for _ in 0..3 {
        for (path, body_len) in EXPECTED_ENDPOINTS {
            assert_ok(&client.get(path), body_len, "keep-alive");
        }
        assert_empty(&client.get("/missing"), 404, "keep-alive");
    }
    client.expect_open();
    client.send(b"GET /1kib HTTP/1.1\r\nConnection: close\r\n\r\n");
    assert_ok(&client.response(false), 1024, "close");
    client.expect_eof();
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    let mut requests = Vec::new();
    for (path, _) in EXPECTED_ENDPOINTS.iter().rev() {
        requests.extend_from_slice(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes());
    }
    client.send(&requests);
    for (_, body_len) in EXPECTED_ENDPOINTS.iter().rev() {
        assert_ok(&client.response(false), *body_len, "keep-alive");
    }
    client.expect_open();
}

#[test]
fn unknown_path_is_not_found() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    for path in ["/", "/2kib", "/1kib/x", "/1KIB"] {
        assert_empty(&client.get(path), 404, "keep-alive");
    }
    assert_ok(&client.get("/0b?query"), 0, "keep-alive");
}

#[test]
fn head_sends_the_head_only() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    for (path, body_len) in EXPECTED_ENDPOINTS {
        client.send(format!("HEAD {path} HTTP/1.1\r\n\r\n").as_bytes());
        let response = client.response(true);
        assert_eq!(response.status, 200);
        assert_eq!(response.content_length(), body_len);
        // A body sent by mistake would be read as the next response.
        assert_ok(&client.get("/0b"), 0, "keep-alive");
    }
}

#[test]
fn other_methods_are_not_allowed() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    client.send(b"DELETE /0b HTTP/1.1\r\n\r\n");
    let response = client.response(false);
    assert_empty(&response, 405, "keep-alive");
    assert_eq!(response.header("Allow"), Some("GET, HEAD"));
    assert_ok(&client.get("/0b"), 0, "keep-alive");
}

#[test]
fn request_split_into_single_bytes() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    client.stream.set_nodelay(true).unwrap();
    for &byte in b"GET /1kib HTTP/1.1\r\nHost: backend\r\n\r\n" {
        client.send(&[byte]);
        thread::sleep(Duration::from_millis(1));
    }
    assert_ok(&client.response(false), 1024, "keep-alive");
}

#[test]
fn request_body_is_skipped() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    // In one segment with the next request.
    client.send(b"GET /0b HTTP/1.1\r\nContent-Length: 5\r\n\r\nhelloGET /1kib HTTP/1.1\r\n\r\n");
    assert_ok(&client.response(false), 0, "keep-alive");
    assert_ok(&client.response(false), 1024, "keep-alive");
    // Arriving after the response, in pieces.
    client.send(b"GET /0b HTTP/1.1\r\nContent-Length: 70000\r\n\r\n");
    assert_ok(&client.response(false), 0, "keep-alive");
    client.send(&[b'x'; 69_999]);
    client.expect_open();
    client.send(b"xGET /0b HTTP/1.1\r\n\r\n");
    assert_ok(&client.response(false), 0, "keep-alive");
}

#[test]
fn http10_closes_unless_asked_to_keep_alive() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    client.send(b"GET /1kib HTTP/1.0\r\nConnection: keep-alive\r\n\r\n");
    assert_ok(&client.response(false), 1024, "keep-alive");
    client.send(b"GET /1kib HTTP/1.0\r\n\r\n");
    assert_ok(&client.response(false), 1024, "close");
    client.expect_eof();
}

#[test]
fn malformed_requests_are_answered_then_closed() {
    let addr = start(1);
    // Exactly the limit and no terminator: the server has read all of it
    // when it rejects it, so closing does not reset the connection.
    let mut oversized = b"GET /0b HTTP/1.1\r\nX: ".to_vec();
    oversized.resize(MAX_HEAD_LEN, b'a');
    let cases: [(&[u8], u16); 4] = [
        (b"GET /0b\r\n\r\n", 400),
        (&oversized, 431),
        (
            b"POST /0b HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
            501,
        ),
        (b"GET /0b HTTP/2.0\r\n\r\n", 505),
    ];
    for (request, status) in cases {
        let mut client = Client::connect(addr);
        // A valid request first: a rejection also ends a kept-alive connection.
        assert_ok(&client.get("/0b"), 0, "keep-alive");
        client.send(request);
        assert_empty(&client.response(false), status, "close");
        client.expect_eof();
    }
}

#[test]
fn response_is_sent_after_the_client_half_closes() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    client.send(b"GET /1mib HTTP/1.1\r\n\r\nGET /0b HTTP/1.1\r\n\r\n");
    client.stream.shutdown(Shutdown::Write).unwrap();
    assert_ok(&client.response(false), 1_048_576, "keep-alive");
    assert_ok(&client.response(false), 0, "keep-alive");
    client.expect_eof();
}

/// More pipelined 1 MiB responses than the loopback socket buffers hold
/// (`net.ipv4.tcp_wmem` and `tcp_rmem` maxima are a few MiB by default).
const OVERFLOWING_RESPONSES: usize = 64;

fn pipeline_large_responses(client: &mut Client) {
    let requests = "GET /1mib HTTP/1.1\r\n\r\n".repeat(OVERFLOWING_RESPONSES);
    client.send(requests.as_bytes());
}

#[test]
fn a_full_socket_buffer_pauses_the_response_until_the_client_reads() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    pipeline_large_responses(&mut client);
    // Let the server fill both socket buffers and block on writing.
    thread::sleep(Duration::from_millis(200));
    for _ in 0..OVERFLOWING_RESPONSES {
        assert_ok(&client.response(false), 1_048_576, "keep-alive");
    }
    assert_ok(&client.get("/1kib"), 1024, "keep-alive");
}

#[test]
fn a_client_reset_while_a_response_is_written_only_drops_that_connection() {
    let addr = start(1);
    let mut client = Client::connect(addr);
    pipeline_large_responses(&mut client);
    assert_ok(&client.response(false), 1_048_576, "keep-alive");
    // Closing with unread input resets the connection under the server's
    // pending write.
    drop(client);
    thread::sleep(Duration::from_millis(50));
    assert_ok(&Client::connect(addr).get("/1kib"), 1024, "keep-alive");
}

#[test]
fn concurrent_connections_are_all_served() {
    let addr = start(2);
    let clients: Vec<_> = (0..32)
        .map(|_| {
            thread::spawn(move || {
                let mut client = Client::connect(addr);
                for _ in 0..20 {
                    for (path, body_len) in EXPECTED_ENDPOINTS {
                        assert_ok(&client.get(path), body_len, "keep-alive");
                    }
                }
            })
        })
        .collect();
    for client in clients {
        client.join().expect("client thread");
    }
}

#[test]
fn an_address_in_use_is_refused() {
    let addr = start(2);
    let err = Server::bind(addr, NonZeroUsize::new(1).unwrap()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrInUse);
    // The running server is unaffected.
    assert_ok(&Client::connect(addr).get("/0b"), 0, "keep-alive");
}

/// The binary, killed when dropped.
struct Backend(Child);

impl Drop for Backend {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn backend(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_latency-backend"));
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

#[test]
fn binary_reports_its_address_and_serves() {
    let mut child = Backend(
        backend(&["--listen", "127.0.0.1:0", "--threads", "2"])
            .spawn()
            .expect("spawn the backend"),
    );
    let mut line = String::new();
    BufReader::new(child.0.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("read the ready line");
    let addr: SocketAddr = line
        .trim_end()
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("unexpected ready line {line:?}"))
        .parse()
        .expect("an address");
    assert_ne!(addr.port(), 0);
    assert_ok(&Client::connect(addr).get("/100kib"), 102_400, "keep-alive");

    let output = backend(&["--listen", &addr.to_string(), "--threads", "1"])
        .output()
        .expect("run a second backend");
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!("cannot listen on {addr}")),
        "{stderr}"
    );
    assert!(output.stdout.is_empty(), "no ready line when bind fails");
}

#[test]
fn binary_rejects_bad_arguments() {
    for args in [
        &["--threads", "2"][..],
        &["--listen", "127.0.0.1:0", "--threads", "0"],
        &["--listen", "127.0.0.1:0", "--threads", "2", "extra"],
    ] {
        let output = backend(args).output().expect("run the backend");
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("usage: latency-backend"));
    }
    let output = backend(&["--help"]).output().expect("run the backend");
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("usage: latency-backend"));
}
