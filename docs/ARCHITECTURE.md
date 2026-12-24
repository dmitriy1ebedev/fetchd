# fetchd Manager

Status: DESIGN / IMPLEMENTATION PENDING

## Architecture

- Rust native ARM64.
- Single transport core.
- Tokio asynchronous runtime.
- Axum REST API.
- Clap CLI.
- Ratatui and Crossterm TUI.
- SQLite WAL persistent queue.
- launchd supervised daemon.
- Structured Tracing logs.
- OpenAPI specification.

## Security

- API binds to loopback by default.
- Proposed address: 127.0.0.1:8765.
- Verify port availability before deployment.
- Authentication required for management API.
- Secrets excluded from logs and Obsidian.
- Explicit permitted destination directories.
- Reject unsafe paths and symbolic links.
- Protect against SSRF and unsafe redirects.
- No unrestricted shell execution.
- No unrestricted root permissions.
- No overwrite of existing unverified files.
- Trusted checksums preferred.
- Atomic publication without overwrite.

## Job lifecycle

QUEUED
RUNNING
PAUSING
PAUSED
RETRY_WAIT
VERIFYING
COMPLETED
FAILED
CANCELLED
RECOVERING

## Recovery

- Persistent SQLite WAL state.
- Idempotency keys.
- Transactional state transitions.
- Worker leases.
- Bounded retries and timeouts.
- Resume after interruption.
- No duplicate destination writers.
- Preserve partial files.
- Recover interrupted jobs after restart.

## CLI

fetch add
fetch hf
fetch github
fetch list
fetch status
fetch pause
fetch resume
fetch cancel
fetch retry
fetch priority
fetch limit
fetch verify
fetch doctor
fetch tui

All ordinary commands terminate.
TUI requires explicit invocation.
JSON output supported for automation.
No infinite monitoring by default.

## API

GET  /api/v1/health
GET  /api/v1/jobs
POST /api/v1/jobs
GET  /api/v1/jobs/{id}
POST /api/v1/jobs/{id}/pause
POST /api/v1/jobs/{id}/resume
POST /api/v1/jobs/{id}/cancel
POST /api/v1/jobs/{id}/retry
POST /api/v1/jobs/{id}/verify
GET  /api/v1/metrics
GET  /api/v1/events
GET  /api/v1/openapi.json

## Resource management

- Adaptive concurrency.
- Parallel segmented downloads.
- Network bandwidth limits.
- Disk and CPU pressure awareness.
- Inference-aware scheduling.
- Gaming mode.
- HTTP/2 support.
- HTTP/3 and Xet research.

## Acceptance

- Preserve existing 14 functional tests.
- Queue persistence and restart tests.
- API authentication tests.
- Idempotency tests.
- Concurrent worker tests.
- Pause and resume tests.
- Destination isolation tests.
- Real network integrity tests.
- Rust versus Go performance benchmarks.
- No production replacement before acceptance.

## Universal agent download engine
HTTP/HTTPS is the provider-independent transport. Provider adapters are optional
metadata and authentication helpers, not an exhaustive source list.
The authenticated loopback API defaults to local test URLs. Explicit
FETCHD_NETWORK_MODE=trusted-agent enables arbitrary HTTP/HTTPS sources,
including LAN services. This mode is for trusted local agents only, not
untrusted tenants or an externally exposed API. URLs may contain sensitive
signed query parameters and must be treated as private queue data.
Other protocols require separate transport implementations.
