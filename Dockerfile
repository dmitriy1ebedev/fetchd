FROM rust:slim AS builder
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY . .
ENV CARGO_TARGET_DIR=/target
RUN cargo build --release --locked

FROM debian:stable-slim
RUN apt-get update && apt-get install -y --no-install-recommends libssl3 ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 fetchd
COPY --from=builder /target/release/fetchd /usr/local/bin/fetchd
USER 10001
EXPOSE 8765
ENTRYPOINT ["/usr/local/bin/fetchd"]
