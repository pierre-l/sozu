//! The listeners and the worker event loops.
//!
//! Each worker thread owns one `SO_REUSEPORT` listener on the shared address
//! and an edge-triggered mio event loop, so the kernel spreads incoming
//! connections over the workers and a connection never changes thread.
//! Nothing is shared between workers but the immutable response table.

use std::{
    convert::Infallible,
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr},
    num::NonZeroUsize,
    sync::mpsc,
    thread,
};

use mio::{
    Events, Interest, Poll, Token,
    event::Event,
    net::{TcpListener, TcpStream},
};
use slab::Slab;
use socket2::{Domain, Protocol, Socket, Type};

use crate::{
    http::{self, MAX_HEAD_LEN, Parsed},
    response::{Responses, responses},
};

/// Asked of `listen(2)`; the kernel caps it at `net.core.somaxconn`.
const BACKLOG: i32 = 65_535;

const LISTENER: Token = Token(usize::MAX);

/// Bytes read from a socket per `read(2)`.
const READ_CHUNK: usize = 64 * 1024;

/// A bound, not yet running, server.
#[derive(Debug)]
pub struct Server {
    listeners: Vec<Socket>,
    local_addr: SocketAddr,
}

impl Server {
    /// Binds one listener per worker thread to `addr`.
    ///
    /// The address must be free: a probe socket without `SO_REUSEPORT` is
    /// bound first, so a stale backend still listening there makes this fail
    /// with `AddrInUse` instead of silently sharing the port with it. Port 0
    /// picks a free port, and every listener gets that same port.
    pub fn bind(addr: SocketAddr, threads: NonZeroUsize) -> io::Result<Self> {
        let local_addr = {
            let probe = new_socket(addr)?;
            probe.bind(&addr.into())?;
            probe
                .local_addr()?
                .as_socket()
                .ok_or_else(|| io::Error::other("bound address is not an IP address"))?
        };
        let listeners = (0..threads.get())
            .map(|_| {
                let socket = new_socket(local_addr)?;
                socket.set_reuse_port(true)?;
                socket.set_nonblocking(true)?;
                socket.bind(&local_addr.into())?;
                socket.listen(BACKLOG)?;
                Ok(socket)
            })
            .collect::<io::Result<Vec<_>>>()?;
        debug_assert_eq!(listeners.len(), threads.get());
        debug_assert_ne!(local_addr.port(), 0);
        Ok(Self {
            listeners,
            local_addr,
        })
    }

    /// The address the server listens on, with the actual port.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Runs the workers. It returns only when one of them fails, with that
    /// worker's error; the other workers are still running at that point.
    pub fn run(self) -> io::Result<Infallible> {
        let responses = responses();
        let (failed, failure) = mpsc::channel();
        for (index, socket) in self.listeners.into_iter().enumerate() {
            let listener = TcpListener::from_std(socket.into());
            let failed = failed.clone();
            thread::Builder::new()
                .name(format!("worker-{index}"))
                .spawn(move || {
                    let result = Worker::new(listener, responses).and_then(Worker::run);
                    // The receiver lives as long as `run`, which waits on it.
                    let _ = failed.send((index, result));
                })?;
        }
        drop(failed);
        // Only reachable without a result if every worker panicked, which
        // the `panic = "abort"` profiles of the binary rule out.
        let (index, Err(err)) = failure
            .recv()
            .map_err(|_| io::Error::other("every worker exited without a result"))?;
        Err(io::Error::new(err.kind(), format!("worker {index}: {err}")))
    }
}

fn new_socket(addr: SocketAddr) -> io::Result<Socket> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    // SO_REUSEADDR lets a restarted backend bind while connections from the
    // previous run sit in TIME_WAIT; it never allows sharing a port that has
    // a listener, which is what the probe in `Server::bind` relies on.
    socket.set_reuse_address(true)?;
    Ok(socket)
}

struct Worker {
    poll: Poll,
    listener: TcpListener,
    conns: Slab<Conn>,
    responses: &'static Responses,
    scratch: Box<[u8]>,
}

impl Worker {
    fn new(mut listener: TcpListener, responses: &'static Responses) -> io::Result<Self> {
        let poll = Poll::new()?;
        poll.registry()
            .register(&mut listener, LISTENER, Interest::READABLE)?;
        Ok(Self {
            poll,
            listener,
            conns: Slab::new(),
            responses,
            scratch: vec![0; READ_CHUNK].into_boxed_slice(),
        })
    }

    fn run(mut self) -> io::Result<Infallible> {
        let mut events = Events::with_capacity(1024);
        loop {
            match self.poll.poll(&mut events, None) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
            for event in &events {
                match event.token() {
                    LISTENER => self.accept()?,
                    Token(key) => {
                        if let Some(conn) = self.conns.get_mut(key) {
                            conn.on_event(event);
                        }
                        self.drive(key);
                    }
                }
            }
        }
    }

    /// Accepts every pending connection: the listener is edge-triggered.
    fn accept(&mut self) -> io::Result<()> {
        loop {
            let (mut stream, _) = match self.listener.accept() {
                Ok(accepted) => accepted,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(err) if is_transient_accept_error(&err) => continue,
                Err(err) => {
                    // Typically EMFILE or ENOBUFS: the pending connections
                    // stay queued and are retried on the next listener event.
                    eprintln!("latency-backend: accept failed: {err}");
                    return Ok(());
                }
            };
            // The responses are written whole, so Nagle could only delay the
            // tail of a large one.
            if stream.set_nodelay(true).is_err() {
                continue;
            }
            let entry = self.conns.vacant_entry();
            debug_assert_ne!(Token(entry.key()), LISTENER);
            self.poll.registry().register(
                &mut stream,
                Token(entry.key()),
                Interest::READABLE | Interest::WRITABLE,
            )?;
            let key = entry.key();
            entry.insert(Conn::new(stream));
            // Bytes that arrived before the registration raise no edge.
            self.drive(key);
        }
    }

    /// Runs connection `key` until it would block, and drops it once closed.
    fn drive(&mut self, key: usize) {
        let Some(conn) = self.conns.get_mut(key) else {
            // An event queued for a connection closed earlier in the batch.
            return;
        };
        if let Ok(State::Open) = conn.drive(self.responses, &mut self.scratch) {
            return;
        }
        let mut conn = self.conns.remove(key);
        // Errors here only mean the peer is already gone.
        let _ = self.poll.registry().deregister(&mut conn.stream);
        let _ = conn.stream.shutdown(Shutdown::Write);
    }
}

/// Errors after which the next queued connection can still be accepted.
fn is_transient_accept_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::Interrupted
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

#[derive(Debug, PartialEq, Eq)]
enum State {
    /// Waiting for the socket to become readable or writable again.
    Open,
    /// Done: drop the connection.
    Closed,
}

struct Conn {
    stream: TcpStream,
    /// Received bytes not yet consumed: the start of the next request head.
    input: Vec<u8>,
    /// Body bytes of the current request still to be discarded.
    skip: u64,
    /// The response being written, and how much of it is written.
    output: &'static [u8],
    written: usize,
    /// Close once `output` is written.
    close_after_output: bool,
    /// The peer has half-closed: no more requests will arrive.
    peer_closed: bool,
    /// The socket may hold unread input. Cleared after a read that leaves
    /// the receive queue empty, set by the next readable event.
    readable: bool,
    /// An event reported a hang-up or an error. Sticky: the FIN or reset it
    /// announces is only seen by a read, which a short read must not skip.
    read_closed: bool,
}

impl Conn {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            input: Vec::with_capacity(1024),
            skip: 0,
            output: &[],
            written: 0,
            close_after_output: false,
            peer_closed: false,
            // Bytes that arrived before the registration raise no event.
            readable: true,
            read_closed: false,
        }
    }

    /// Records the readiness one event reports, for the next `drive`.
    fn on_event(&mut self, event: &Event) {
        let closed = event.is_read_closed() || event.is_error();
        self.read_closed |= closed;
        self.readable |= event.is_readable() || closed;
        debug_assert!(!closed || (self.readable && self.read_closed));
    }

    /// Writes the pending response, answers the requests already received
    /// one at a time, then reads more, until the socket would block or the
    /// connection is done. Requests are only parsed once the previous
    /// response is fully written, so a pipelining client cannot make the
    /// backend buffer output.
    fn drive(&mut self, responses: &'static Responses, scratch: &mut [u8]) -> io::Result<State> {
        loop {
            self.check_invariants();
            if self.written < self.output.len() {
                match self.stream.write(&self.output[self.written..]) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => self.written += n,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(State::Open),
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                    Err(err) => return Err(err),
                }
                continue;
            }
            if self.close_after_output {
                return Ok(State::Closed);
            }

            self.discard_body();
            if self.skip == 0 {
                match http::parse(&self.input) {
                    Parsed::Request(req) => {
                        self.output = responses.answer(&req);
                        self.written = 0;
                        self.close_after_output = !req.keep_alive;
                        self.skip = req.body_len;
                        self.input.drain(..req.head_len);
                        continue;
                    }
                    Parsed::Reject(reject) => {
                        self.output = responses.reject(reject);
                        self.written = 0;
                        self.close_after_output = true;
                        self.input.clear();
                        continue;
                    }
                    Parsed::Partial => {}
                }
            }

            // Everything received is answered: wait for the next request.
            if self.peer_closed {
                return Ok(State::Closed);
            }
            if !self.readable {
                return Ok(State::Open);
            }
            match self.stream.read(scratch) {
                Ok(0) => self.peer_closed = true,
                Ok(n) => {
                    self.input.extend_from_slice(&scratch[..n]);
                    // A read shorter than the buffer emptied the receive
                    // queue of data. Skipping the read that would only
                    // return WouldBlock saves a syscall per request, and is
                    // sound on Linux: epoll reports every arrival after this
                    // read as a new edge (tokio's `PollEvented::poll_read`
                    // clears its readable bit the same way). A FIN or reset
                    // already queued behind the data raises no new edge,
                    // though, so once an event has reported one the read is
                    // never skipped (tokio keeps its read-closed and error
                    // readiness sticky for the same reason).
                    self.readable = n == scratch.len() || self.read_closed;
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.readable = false;
                    return Ok(State::Open);
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
    }

    /// Drops as much of the current request's body as has been received.
    fn discard_body(&mut self) {
        let before = self.input.len();
        let n = usize::try_from(self.skip).map_or(before, |skip| skip.min(before));
        self.input.drain(..n);
        self.skip -= n as u64;
        debug_assert!(self.skip == 0 || self.input.is_empty());
        debug_assert_eq!(self.input.len(), before - n);
    }

    fn check_invariants(&self) {
        debug_assert!(self.written <= self.output.len());
        debug_assert!(
            !self.close_after_output || !self.output.is_empty(),
            "a connection marked for closing always has a response to send first"
        );
        debug_assert!(
            self.input.len() < MAX_HEAD_LEN + READ_CHUNK,
            "an oversized head is rejected before more is read"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{Shutdown, TcpListener as StdListener, TcpStream as StdStream},
        time::{Duration, Instant},
    };

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(10);
    const REQUEST: &[u8] = b"GET /1kib HTTP/1.1\r\nHost: t\r\n\r\n";

    /// A `Conn` registered as `Worker::accept` registers it, with the
    /// client end of its loopback connection.
    struct Pair {
        poll: Poll,
        events: Events,
        conn: Conn,
        client: StdStream,
        scratch: Box<[u8]>,
    }

    impl Pair {
        fn new() -> Self {
            let listener = StdListener::bind("127.0.0.1:0").unwrap();
            let client = StdStream::connect(listener.local_addr().unwrap()).unwrap();
            client.set_read_timeout(Some(TIMEOUT)).unwrap();
            let (server, _) = listener.accept().unwrap();
            server.set_nonblocking(true).unwrap();
            let mut stream = TcpStream::from_std(server);
            let poll = Poll::new().unwrap();
            poll.registry()
                .register(
                    &mut stream,
                    Token(0),
                    Interest::READABLE | Interest::WRITABLE,
                )
                .unwrap();
            Self {
                poll,
                events: Events::with_capacity(16),
                conn: Conn::new(stream),
                client,
                scratch: vec![0; READ_CHUNK].into_boxed_slice(),
            }
        }

        fn drive(&mut self) -> State {
            self.conn
                .drive(responses(), &mut self.scratch)
                .expect("no socket error")
        }

        /// Hands every pending event to the connection, as `Worker::run`
        /// does, without driving it, until one satisfies `done`.
        fn harvest_until(&mut self, done: impl Fn(&Event) -> bool) {
            let deadline = Instant::now() + TIMEOUT;
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "the expected event never arrived");
                self.poll.poll(&mut self.events, Some(left)).unwrap();
                let mut seen = false;
                for event in &self.events {
                    self.conn.on_event(event);
                    seen |= done(event);
                }
                if seen {
                    return;
                }
            }
        }

        /// Reads one `/1kib` response from the client end.
        fn read_response(&mut self) {
            let Parsed::Request(req) = http::parse(REQUEST) else {
                panic!("REQUEST is a complete request");
            };
            let mut response = vec![0; responses().answer(&req).len()];
            self.client.read_exact(&mut response).unwrap();
            assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
        }
    }

    /// The FIN that follows a request in the same event batch must be seen
    /// even though the read that returns the request is short: no further
    /// edge will ever announce it.
    #[test]
    fn a_fin_queued_behind_a_request_closes_the_connection() {
        let mut pair = Pair::new();
        // A first exchange, so the registration's initial event is spent.
        assert_eq!(pair.drive(), State::Open);
        pair.client.write_all(REQUEST).unwrap();
        pair.harvest_until(Event::is_readable);
        assert_eq!(pair.drive(), State::Open);
        pair.read_response();

        // The request and the half-close are both queued before the event
        // that reports them is handled.
        pair.client.write_all(REQUEST).unwrap();
        pair.client.shutdown(Shutdown::Write).unwrap();
        pair.harvest_until(Event::is_read_closed);
        assert_eq!(pair.drive(), State::Closed);
        pair.read_response();
    }

    /// The same for a partial request head followed by a FIN.
    #[test]
    fn a_fin_queued_behind_a_partial_head_closes_the_connection() {
        let mut pair = Pair::new();
        assert_eq!(pair.drive(), State::Open);
        pair.client.write_all(&REQUEST[..10]).unwrap();
        pair.client.shutdown(Shutdown::Write).unwrap();
        pair.harvest_until(Event::is_read_closed);
        assert_eq!(pair.drive(), State::Closed);
    }
}
