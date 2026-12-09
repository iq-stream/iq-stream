# syntax=docker/dockerfile:1
# IQ, this repository's server, built from the working tree in release mode, as the benchmark
# measures it. Its context is the repository root, cut down to the build's inputs by
# Dockerfile.dockerignore beside this file. bench/run.js builds it before every run, so the
# benchmark never measures an old binary; when nothing changed, Docker's cache makes that instant,
# and Cargo's caches below keep a rebuild to the crates that changed.
FROM rust:1.100-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/iq-stream /iq-stream

FROM debian:trixie-slim
COPY --from=build /iq-stream /usr/local/bin/iq-stream
CMD ["iq-stream"]
