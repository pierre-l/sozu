//! The cost of one clock read, for the TSC rule of `doc/latency_trace.md` §7:
//! the latency trace reads the clock about 8 times per request, and moves
//! from `Instant` to the TSC only if that is measured to matter.
//!
//! `cargo bench -p sozu-lib --features latency-trace --bench clock_read`, on
//! the benchmark host.

use std::{hint::black_box, time::Instant};

use criterion::{Criterion, criterion_group, criterion_main};

fn clock_read(c: &mut Criterion) {
    let mut group = c.benchmark_group("clock_read");
    group.bench_function("instant_now", |b| b.iter(|| black_box(Instant::now())));
    #[cfg(feature = "latency-trace")]
    {
        // Recording is on once a buffer is installed; `now` reads no clock
        // before that.
        sozu_lib::latency::install(
            sozu_lib::latency::RecordBuffer::try_with_capacity(0).expect("an empty buffer fits"),
        );
        group.bench_function("latency_now", |b| {
            b.iter(|| black_box(sozu_lib::latency::now()))
        });
    }
    #[cfg(target_arch = "x86_64")]
    group.bench_function("rdtsc", |b| {
        b.iter(|| {
            // SAFETY: `rdtsc` exists on every x86_64 CPU and only reads the
            // timestamp counter; it touches no memory.
            black_box(unsafe { core::arch::x86_64::_rdtsc() })
        })
    });
    group.finish();
}

criterion_group!(benches, clock_read);
criterion_main!(benches);
