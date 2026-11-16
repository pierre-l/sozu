# latency-backend

The fixed-response HTTP/1.1 server behind every scenario of the latency
benchmark ([`../PLAN.md`](../PLAN.md) §3 "Backend"). It is its own crate with
its own `[workspace]` table, so it is not a member of the Sōzu workspace and
`cargo build` at the repository root does not build it.

```bash
cd bench/latency/backend
cargo build --release --locked
target/release/latency-backend --listen 127.0.0.1:0 --threads 2
# listening on 127.0.0.1:41233
```

- `--listen <IP:PORT>` is required; port 0 picks a free port. The actual
  address is printed as `listening on <IP:PORT>` on stdout once the server
  accepts connections, so a runner can wait for that line.
- `--threads <N>` is required. CPU pinning is left to the caller
  (`taskset -c`), as `run.py` does it from `lscpu -e`.
- Binding fails if anything already listens on the address, so a stale
  backend from an earlier run cannot silently take part of the traffic.
- The process runs until it is killed.
- Each connection holds one file descriptor, and the server does not raise
  its own `RLIMIT_NOFILE`. The caller must give it a soft limit above the
  largest connection count of a run (16,384 in PLAN.md §4 S2, plus a few):
  `run.py` can call `resource.setrlimit` before starting it, or the shell
  `ulimit -n`. With the limit too low, `accept` fails with `EMFILE`, which is
  logged, and the refused connections wait in the listen backlog until the
  next new connection arrives, so clients stall rather than fail.

## Endpoints

| Path | Body |
|---|---|
| `/0b` | 0 B |
| `/1kib` | 1,024 B |
| `/100kib` | 102,400 B |
| `/1mib` | 1,048,576 B |

`GET` returns `200` with the body; `HEAD` returns the same head without it.
Every response carries the same headers, in this order:
`Server: latency-backend`, `Content-Type: application/octet-stream`,
`Content-Length`, then `Connection: keep-alive` or `Connection: close`.
There is no `Date` header, so a response is byte-identical from one request
to the next. A query string is ignored.

| Request | Response |
|---|---|
| Unknown path | `404`, empty body, connection kept open |
| Other method | `405` with `Allow: GET, HEAD`, connection kept open |
| Malformed head, or unusable `Content-Length` | `400`, then close |
| Head over 8 KiB | `431`, then close |
| `Transfer-Encoding` (chunked bodies are not decoded) | `501`, then close |
| `HTTP/` version other than 1.0 and 1.1 | `505`, then close |

HTTP/1.1 connections stay open unless the request says `Connection: close`;
HTTP/1.0 ones only with `Connection: keep-alive`. Pipelined requests are
answered in order, and a request body announced by `Content-Length` is
discarded. When it closes a connection, the server does not wait for the
client to finish sending: a client that pipelines past a closing request can
see a reset.

## Design

- One worker thread per `--threads`, each with its own `SO_REUSEPORT`
  listener and edge-triggered [mio](https://docs.rs/mio) event loop. The
  kernel spreads connections over the workers, and a connection stays on its
  worker.
- Every response is serialized once at startup. Answering a request costs no
  allocation or formatting, only a write of a borrowed slice.
- The next pipelined request is parsed only once the previous response is
  fully written, so output never queues up in the backend.
- `TCP_NODELAY` is set on every connection.
- `panic = "abort"`, so a failing worker takes the whole server down instead
  of silently leaving it with fewer threads.

## Tests

```bash
cargo nextest run --locked        # or cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
cargo +nightly fmt --check
```

`tests/contract.rs` checks the response contract over real sockets: status,
headers, `Content-Length` and body size per endpoint, keep-alive over many
requests, pipelining, `HEAD`, unknown paths, request bodies, error responses,
writes that block on a full socket buffer, and the binary's command line.
The unit tests in `src/server.rs` drive one connection directly to check that
a FIN or reset queued behind a request in the same event is still seen.

## Headroom check (milestone 1)

Run on 2026-11-17 on the test bed of PLAN.md §3 (Ryzen 7 5800X3D, Linux 7.0,
governor `performance`, boost off, desktop session running), release build,
backend on cores 2–3 (`taskset -c 2,3`, `--threads 2`), oha 1.17.0 in Docker on
cores 4–6, SMT siblings idle, 10 s runs over loopback:

```bash
docker run --rm --network host --cpuset-cpus 4-6 \
  ghcr.io/hatoo/oha@sha256:9e8cd7468794d692acda410de42738aa1d2fa0268a5c56d1d58581874ee2b0eb \
  -z 10s -c 64 -w [-q <rate> --latency-correction] --no-tui --output-format json \
  http://127.0.0.1:<port>/1kib
```

| Run | Achieved rate | Backend CPU (of 200%) | oha CPU (of 300%) |
|---|---|---|---|
| `/1kib`, no `-q` (as fast as possible) | 176,327 req/s | 157% | 269% |
| `/1kib`, no `-q`, oha on 8 hardware threads, `-c 128` | 209,431 req/s | 187% | 498% (of 800%) |
| `/1kib`, `-q 100000` | 99,982 req/s | 102% | 148% |
| `/0b`, `-q 50000` | 49,988 req/s | 50% | 78% |
| `/100kib`, `-q 10000` | 9,998 req/s | 28% | 45% |
| `/1mib`, `-q 1000` | 1,000 req/s | 20% | 24% |

Every request got a `200` with the expected size. With the client on the
three cores the plan gives it, oha saturates first: given more cores it gets
about 19% more out of the same backend. The backend's own ceiling is about
210,000 req/s for 1 KiB, at about 9–10 µs of CPU per request, of which about
1.2 µs is user space and the rest is the kernel's loopback TCP path. A proxy
on one core pays that kernel path twice per request (client and backend
sides), so it should stay well below the backend's ceiling; the
backend-headroom check of PLAN.md §6 verifies this on every step.
