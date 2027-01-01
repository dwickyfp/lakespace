# One LakeSpace engine executable serves the gateway, scheduler and executor
# roles in separate processes. The HTTP front door is independent of SQL.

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
      -p lakespace-server --bin lakespace-server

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
# Existing Compose entry points use this name for both worker roles.
RUN ln -s lakespace-gateway /usr/local/bin/lakespace-worker
USER lakespace-gateway
ENTRYPOINT ["/usr/local/bin/lakespace-gateway"]
