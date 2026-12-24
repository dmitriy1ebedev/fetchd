<div align="center">

# fetchd

**Universal Download Engine**

**English** · [Русский](README.ru.md)

[![Version](https://img.shields.io/badge/version-0.1.0-blue?style=flat-square)](https://github.com/dmitriy1ebedev/fetchd/releases)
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
