# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder
WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY cli ./cli

RUN cargo build --release --locked --bin agent-replay

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 10001 appuser
USER appuser
WORKDIR /work

COPY --from=builder /src/target/release/agent-replay /usr/local/bin/agent-replay
ENTRYPOINT ["agent-replay"]
CMD ["--help"]
