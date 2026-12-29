# lakespace-gateway: the LakeSpace engine's Flight SQL gateway (engine/crates/lakespace-gateway),
# the HTTP front door, lakespace-server (engine/crates/lakespace-server), and the
# distributed scheduler/executor, lakespace-worker (engine/crates/lakespace-worker).
# Built from the engine workspace with its pinned toolchain and lockfile;
# the runtime image holds the binary only and runs as an unprivileged user.

FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS build
# aws-lc-sys (TLS) builds with CMake.
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY engine/ ./
# Parallel rustc jobs; empty means one per CPU. A builder with little memory
# (prod-local on an 8 GiB Docker VM) passes 1: two of the largest crates
# compiling at once are killed for memory there.
ARG LAKESPACE_CARGO_JOBS=
RUN cargo build --locked --release ${LAKESPACE_CARGO_JOBS:+--jobs "$LAKESPACE_CARGO_JOBS"} \
      -p lakespace-gateway --bin lakespace-gateway \
      -p lakespace-server --bin lakespace-server \
      -p lakespace-worker --bin lakespace-worker

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10010 --no-create-home lakespace-gateway \
 && install -d -o 10010 -g 10010 -m 0700 /var/cache/lakespace-metadata /var/cache/lakespace-data
# The disk tiers of the Iceberg metadata cache and of the data block cache
# (/var/cache/lakespace-data, configured by the bootstrap). Mount a volume on
# each to keep it across container replacement; a new named volume takes
# this owner and mode.
ENV LAKESPACE_METADATA_CACHE_DIR=/var/cache/lakespace-metadata
COPY --from=build /src/target/release/lakespace-gateway /usr/local/bin/lakespace-gateway
COPY --from=build /src/target/release/lakespace-server /usr/local/bin/lakespace-server
COPY --from=build /src/target/release/lakespace-worker /usr/local/bin/lakespace-worker
USER lakespace-gateway
ENTRYPOINT ["/usr/local/bin/lakespace-gateway"]
