# Changelog

## Unreleased
- Native Rust HTTP/HTTPS downloader, daemon, local API and TUI.
- Persistent queue, leases, retry, pause/resume and recovery.
- Parallel range transfers and SHA256 verification.
- Torrent engine: vendored rqbit source; authenticated torrent API with Host/Origin allowlist; SSRF source policy incl. post-DNS checks.
- Honest hot config reload: revisions applied immediately, API confirms adoption; no queue stall.
- macOS ARM64 initial release target.
