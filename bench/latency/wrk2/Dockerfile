# wrk2 for the latency benchmark's cross-check (PLAN.md §7, milestone 4).
#
# wrk2 publishes no image, so this builds one: the base is pinned by digest
# and the source by upstream commit (giltene/wrk2 master, its last commit).
# Build it from bench/latency with
#
#   docker build -t latency-wrk2:44a94c1 wrk2
#
# and pin the resulting image id in images.lock (run.py checks it before any
# timed step). The Debian packages come from the archive at build time, so a
# rebuild is not guaranteed to give the same image id; the id in images.lock
# is what was measured.

ARG BASE=debian:bookworm-slim@sha256:f06537653ac770703bc45b4b113475bd402f451e85223f0f2837acbf89ab020a

FROM ${BASE} AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev make libssl-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
# A git source pinned to a commit: BuildKit checks out exactly that commit.
ADD --keep-git-dir=false https://github.com/giltene/wrk2.git#44a94c17d8e6a0bac8559b53da76848e430cb7a7 /src
WORKDIR /src
# The bundled LuaJIT 2.0.3 is built by wrk2's Makefile; -j is safe there.
RUN make -j"$(nproc)" && strip wrk && ./wrk -v | grep -q "wrk 4.0.0"

FROM ${BASE}
RUN apt-get update \
    && apt-get install -y --no-install-recommends libssl3 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/wrk /usr/local/bin/wrk
LABEL org.opencontainers.image.source="https://github.com/giltene/wrk2" \
      org.opencontainers.image.revision="44a94c17d8e6a0bac8559b53da76848e430cb7a7" \
      org.opencontainers.image.version="4.0.0"
USER 65535
ENTRYPOINT ["/usr/local/bin/wrk"]
