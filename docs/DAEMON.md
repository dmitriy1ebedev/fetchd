# fetchd Daemon

Status: implemented; isolated launchd acceptance passed. Experimental daemon.

## Runtime
- Native Rust ARM64, Tokio, launchd.
- One daemon instance protected by an exclusive process lock.
- SQLite WAL as durable job state.
- Bounded worker pool, initial concurrency 4, configurable 1–16.
- Worker lease 60s, renewal and recovery scheduling.
- Graceful SIGTERM, bounded shutdown, no new claims during shutdown.
- Startup recovery before scheduling.
- Structured logs, bounded retry policy and explicit error states.

## Security
- Dedicated user-owned state and download directories.
- No root runtime, no unrestricted filesystem writes.
- Canonical destination validation and symlink protection.
- HTTP(S) URL policy, redirect validation and SSRF controls.
- Loopback REST API on port 8765, bearer authentication.
- Never expose tokens or signed URLs in logs.

## Implementation order
1. Daemon lifecycle, singleton lock and configuration.
2. Scheduler, worker pool and graceful shutdown.
3. Retry policy, progress events and pause/cancel semantics.
4. Authenticated API and CLI.
5. Source adapters, adaptive concurrency and TUI.
6. Launchd deployment and full system acceptance.

## Remaining core risks
- Publication fencing and filesystem durability require further hardening.
- External filesystem mutation and physical power loss not tested.
- Recovery hashing and SQLite blocking operations need bounded execution.
- Production Worker has no fault-injection hook; boundary acceptance uses a separate probe with real transport and queue.
- No claim of exactly-once execution or production readiness yet.
