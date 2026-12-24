<div align="center">

# fetchd

**Universal Download Engine**

**English** · [Русский](README.ru.md)

[![Version](https://img.shields.io/badge/version-0.1.1-blue?style=flat-square)](https://github.com/dmitriy1ebedev/fetchd/releases)
[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white&style=flat-square)](https://github.com/dmitriy1ebedev/fetchd/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-stable-orange?logo=rust&style=flat-square)](Cargo.toml)
[![macOS](https://img.shields.io/badge/macOS-ARM64-black?logo=apple&style=flat-square)](ROADMAP.md)

</div>

Native Rust download engine for AI agents, automation and command-line users. HTTP/HTTPS is the universal transport; Hugging Face and GitHub are optional source adapters.

## Features

- Persistent SQLite queue, bounded workers, leases and retry backoff.
- Parallel range transfers for eligible files with known size and SHA256.
- Pause, resume, cancel, progress and crash recovery.
- Local authenticated REST API, CLI and terminal UI.
- Adaptive scheduling based on host resources.
- Hugging Face and GitHub metadata discovery and batch manifests.

## Why Rust?

| Criterion | Python (CPython) | Go | Rust |
| --- | --- | --- | --- |
| Memory management | Reference counting + cyclic GC | Tracing GC | Ownership / RAII |
| GC pauses | Possible | Possible | No tracing GC |
| Concurrency | asyncio / threads | Goroutines | Async / threads |
| Memory safety | Managed runtime | Managed runtime | Safe Rust guarantees |
| Native ARM64 | Native interpreter | Yes | Yes |
| Standalone executable | Requires runtime packaging | Yes | Yes |
| Allocation control | Limited | Partial | Fine-grained |
| Development effort | Often low | Often low | Depends on complexity |
| Resource destruction | Refcount / GC dependent | GC dependent | Ownership-driven |

Rust was selected for predictable resource lifetimes, explicit control of buffers and concurrency, and a native daemon without a garbage collector. Go and Python remain viable alternatives; language choice alone does not determine download throughput.

**Observed macOS ARM64 footprint:** fetchd 0.1.1, idle daemon RSS approximately 8.7 MiB, instantaneous CPU reading 0.0%, executable approximately 7.6 MiB. Single observation, not a peak-memory or cross-language benchmark. See the initial controlled comparison below.

### Measured performance — macOS ARM64

Mac Studio M5 Max, 1 GiB random payload over loopback HTTP, file write and SHA256 verification, three runs per implementation (median).

| Metric | Python reference | Previous Go CLI | Rust fetchd 0.1.1 |
| --- | ---: | ---: | ---: |
| Throughput (MiB/s) | 1883 | 1048 | 2499 |
| Wall time (s) | 0.544 | 0.977 | 0.410 |
| Peak RSS (MiB) | 22.13 | 9.27 | 9.73 |
| CPU time (s) | 0.50 | 0.92 | 0.58 |

Rust achieved 1.33x Python and 2.38x Go throughput in this test. Go had slightly lower peak RSS; Python used less CPU time. These are implementation-specific loopback results with OS caching, not physical network or sustained SSD limits. GC pauses and concurrent inference impact were not measured. [Raw results and harness](benchmarks/macos-arm64/).

## Quick start

Build from source using a current stable Rust toolchain:

```sh
git clone https://github.com/dmitriy1ebedev/fetchd.git
cd fetchd
cargo build --locked --release --bins
./target/release/fetch --help
./target/release/fetchd --help
```

Download a file (replace the example URL):

```sh
./target/release/fetch get --url https://example.org/file --out ./file
```

Supply --sha256 and --size when trusted metadata is available.

## Daemon and API

```sh
umask 077
mkdir -p "$HOME/.fetchd/state" "$HOME/.fetchd/downloads"
openssl rand -hex 32 > "$HOME/.fetchd/token"
FETCHD_NETWORK_MODE=trusted-agent ./target/release/fetchd --experimental \
  --state-dir "$HOME/.fetchd/state" --root "$HOME/.fetchd/downloads" \
  --token-file "$HOME/.fetchd/token"
```

In another terminal:

```sh
./target/release/fetchctl --token-file "$HOME/.fetchd/token" status
./target/release/fetch-tui --token-file "$HOME/.fetchd/token"
```

Trusted-agent mode permits LAN access. Use only with trusted local clients; the API is not a multi-tenant security boundary.

## Components

| Component | Purpose |
|---|---|
| fetch | Standalone downloader and adapters |
| fetchd | Queue and scheduler daemon |
| fetchctl | API client |
| fetch-tui | Interactive terminal interface |
| fetch-api | Standalone API |
| fetchd_core | Rust library |

## Compatibility and validation

macOS ARM64 is the first target. Local acceptance on Mac Studio: 99 Rust tests, 14 transport checks, 8 commit-boundary checks, launchd restart persistence. Older Apple Silicon and macOS 13 runtime compatibility are not independently verified. Linux is planned. The daemon still requires --experimental; private provider assets and physical power loss have not been tested end-to-end.

## Development

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

## Documentation

[API](docs/API.md) · [Daemon](docs/DAEMON.md) · [Architecture](docs/ARCHITECTURE.md) · [Roadmap](ROADMAP.md) · [Changelog](CHANGELOG.md) · [Security](SECURITY.md)

## License

[Apache License 2.0](LICENSE).
