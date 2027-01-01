# Roadmap

## First public release
- macOS ARM64 native Rust CLI, daemon, API and TUI.
- Universal HTTP/HTTPS transport, optional provider adapters.
- Release only after macOS acceptance and secret review.

## Subsequent releases
- Ubuntu ARM64 VM acceptance and systemd service.
- Linux x86_64 CI and runtime acceptance.
- Additional transports and agent integration examples.
- Expanded credential providers and portability.

## Auth Broker — authenticated downloads

Priority: next implementation milestone; real ChatGPT export acceptance before declaring authenticated downloads ready.

- [x] Synthetic Chromium persistent-profile login survives browser restart and permits verified download.
- [x] Tailnet-only HTTPS reverse proxy tested; temporary endpoint removed after test.
- [ ] Implement isolated, opt-in browser profiles per site/account, private storage and exclusive profile leases.
- [ ] Provide interactive remote browser over HTTPS through Tailscale Serve, usable in iPhone Safari without a monitor or additional client. No public Funnel or exposed DevTools.
- [ ] Issue short-lived, single-use authorization links with authenticated access, expiry, revocation and session isolation; never expose or log credentials, cookies or signed URLs.
- [ ] Support normal website login and MFA; no authentication or anti-bot bypass. Handle unsupported login flows explicitly.
- [ ] Persist AUTH_REQUIRED state across daemon restart; expose status and authorization link through CLI/API/TUI; resume automatically after successful login without consuming retry attempts while waiting.
- [ ] Continue the original download in the authorized browser context; support cancellation, timeout separation, cleanup, integrity verification and resume where the server permits.
- [ ] Implement Chromium first, then WebKit parity; support explicit session revocation and account switching.
- [ ] Test unauthorized access, link expiry/replay, isolation, restart, cancellation, login success/failure, and real ChatGPT export ZIP integrity. Use fresh export link if expired.
- [ ] Document setup, security model and limitations in English and Russian; include agent/OpenClaw integration.

Status: preliminary fixtures only. Auth Broker, interactive login UI and queue integration are not implemented. No active authorization URL.

## fetchd — Native Rust Torrent & Media Engine
User decision: native Rust BitTorrent/media engine, inspired by TorrServer, not a permanent Go wrapper. Evaluate librqbit/rqbit and alternatives, pin dependencies and review licenses/API. Study actual TorrServer and Lampa protocol; implement optional compatible API with magnet/torrent metadata, file selection, HTTP Range streaming, seek-aware piece priority, adaptive prebuffer, cache limits, peer discovery and cancellation. Integrate with fetchd scheduler, resource budgets, inference-aware bandwidth, API/CLI/TUI; preserve HTTP/browser functionality. Test native macOS ARM64 first, then Linux; use legal synthetic/public-domain fixtures and real Lampa playback, seeking, stalls, restart and resource contention. Keep existing TorrServer as reference/fallback until acceptance. After working implementation, add bilingual README acknowledgement/link to upstream TorrServer as inspiration, distinguish independent implementation from reused code and preserve required notices. Apache-2.0 for fetchd subject to dependency compatibility.
Status (2027-01-01): rqbit source vendored under `vendor/rqbit` (preserved snapshot + FETCHD-PROVENANCE.md); torrent API authenticated with Host/Origin allowlist (P0 closed); attempts refunded on shutdown interruption with cooperative cancellation (P1-1); source client denies private/loopback targets incl. post-DNS SSRF (P1-4); honest hot config reload applied immediately with API-confirmed revision. Full suite green on macOS arm64 (fmt clean, clippy clean, 31+ suites, 0 failures; SSRF acceptance requires no sandbox egress proxy). TTFB for /play measured (ignored bench `play_ttfb_measurement`, release): median 0.060 ms, max 0.133 ms for the first byte of a 1 MiB range over locally seeded data; ~0.2 ms for the full range. Adaptive prebuffer at add time (slice D) not required for local data; remote-peer latency is network-bound. Remaining: media engine features (file selection, seek-aware piece priority), TorrServer-compatible API, Lampa acceptance, Linux run.

## AgentBench Local — fetchd real engineering tasks
Use real fetchd roadmap issues as practical model/optimization evaluation alongside controlled inference microbenchmarks. Freeze base commit, task prompt, tools, time/compute budget and acceptance tests; independent isolated git worktrees per model/config, no production credentials or deploy permissions, no automatic merge. Compare task success, cargo fmt/clippy/test/build, hidden regression fixtures, security, measured performance, total time to accepted solution, retries/tool calls/tokens, RAM/swap, patch maintainability. Keep original tests unchanged and independently review patches. Candidate tasks: HTTP hot path, crash recovery, TUI, native Rust torrent/media and TorrServer-compatible API, Auth Broker (normal user authentication only). Integrate winning patches only after independent review and acceptance; record model/config and evidence. Preserve failed attempts and verified corrections as opt-in future learning candidates after secret/license/dedup review; keep held-out tasks separate from training. No artificial token/s target. Status: design recorded, harness not yet implemented.

## AgentBench — integration authorization
User authorizes integrating genuinely verified winning patches into fetchd without another routine approval. Require independent source review, actual functional and regression tests, fmt/clippy/build, relevant performance and security checks, backup and conflict-safe integration preserving local changes. Do not equate generated code or compilation alone with acceptance. For Retry-After pilot, parser alone is not functional integration: verify actual retry scheduling, bounded delays, cancellation/recovery and HTTP fixtures before claiming feature complete. Record provenance, test evidence and rollback in Obsidian. Production deployment/public release remain subject to existing release gates; no unrelated changes.

## AgentBench — complete feature delivery and hot upgrade
User requires practical model tests to deliver complete usable fetchd feature slices, not isolated snippets: implementation across relevant modules, integration, tests, docs and migration/rollback notes. First task Retry-After: HTTP header propagation, bounded retry scheduling, cancellation, persistence/recovery, local HTTP fixtures, regression tests. Give candidates identical frozen worktrees and scoped tools; permit repair rounds, retain original scores and provenance. Independent reviewer checks security, correctness, existing local changes, fmt, strict Clippy, full tests, release build and relevant performance. Integrate accepted patches without routine confirmation. Hot upgrade only after isolated acceptance of active download checkpoint/resume, adapter compatibility, exact integrity and rollback; preserve production queue and partials, verify health and versions afterward. If gates fail retain current production and record blocker. No synthetic snippet alone counts as delivered feature. Update Obsidian and roadmap with evidence.

## AgentBench — iterative delivery until accepted
User requires successive attempts on the same real feature: attempt 1 produces candidate, independent checks identify failures; attempt 2 receives actual diagnostics and previous candidate, repairs it; repeat until accepted and deployed to production fetchd. Preserve original score and all iterations, elapsed time, token usage, tool calls, diagnostics and cumulative cost. Use isolated worktrees, review generated code before execution, no secrets or unrestricted host access. Validate patch, fmt, strict Clippy, full regression, independent fixtures, release build and relevant performance/security. Detect repeated failures or resource exhaustion and escalate to stronger model or supervising engineer rather than endless retries or abandoning the feature. Preserve working changes, backup and isolated hot-upgrade/checkpoint/rollback acceptance before production deployment; verify live health/version and record outcome. No routine user confirmation for accepted patches. Current batch is generation-only; repair orchestration still needs implementation.
