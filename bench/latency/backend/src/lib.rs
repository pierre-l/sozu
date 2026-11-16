//! Fixed-response HTTP/1.1 backend for the Sōzu latency benchmark.
//!
//! See `bench/latency/PLAN.md` §3 "Backend" and `bench/latency/backend/README.md`.
//! It serves bodies of fixed sizes, from responses serialized once at
//! startup, on one edge-triggered event loop per worker thread, so that it is
//! never the bottleneck of the benchmark and adds no variable latency.

pub mod cli;
pub mod http;
pub mod response;
pub mod server;

pub use server::Server;
