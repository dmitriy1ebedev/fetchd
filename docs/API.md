# fetchd REST API and CLI

Status: implemented; experimental daemon.

- Native Axum API integrated into the existing Tokio daemon.
- Loopback binding 127.0.0.1:8765; bearer authentication with constant-time comparison.
- Versioned JSON responses, bounded request bodies, structured errors.
- GET /api/v1/health (liveness/version), GET /api/v1/status (queue/lease/recovery summary), GET /api/v1/jobs, GET /api/v1/jobs/{id}.
- POST /api/v1/jobs with idempotency key and validated destination.
- Explicit cancel, retry, pause, resume and priority transitions; unsupported transitions must fail safely.
- CLI commands health, status, list, add, show, cancel, retry, pause, resume, priority, wait.
- `fetchctl` defaults: token from `--token-file` or `FETCHD_TOKEN_FILE`, else `$HOME/fetchd/token`); port from `--port` or `FETCHD_PORT` (default 8765).
- `fetchctl wait <id> [--poll-ms 1000] [--timeout-secs 0]` polls until `COMPLETED`/`FAILED`/`CANCELLED`; exits non-zero on failure/timeout.
- Validation failures return `{"error":"invalid job","reason":"..."}` with an actionable reason; job responses include `retry_at` (Unix deadline for `RETRY_WAIT`, `null` otherwise).
- Every API route, including the optional TorrServer-compatible torrent/media routes, requires the same bearer token and enforces a Host/Origin allowlist (`localhost`, `127.0.0.1`, `::1` by default; extend via `FETCHD_ALLOWED_HOSTS`). Non-loopback binding is refused without `FETCHD_ALLOW_LAN=1`; authentication still applies.
- Torrent routes (experimental, `--experimental --torrent-root`): `POST /torrents` (`list`/`get`/`add`/`rem`/`set`/`drop`/`wipe`/`accounts`; `add` accepts `seed:true` and an optional `title`; `set {"hash","title"}` renames the display title; `drop` is an alias of `rem` — unregister, files stay on disk; `wipe` unregisters all entries), `POST /torrent/upload` (`?seed=1` for seed mode), `POST /torrent/import`, `GET /play/{hash}/{id}`, `GET /stream`, `GET /stream/{fname}`.
- TorrServer compatibility: the `POST /torrents` JSON shape (`{"action":...,"link":...,"hash":...,"title":...}`) and the `title` display override match TorrServer's torrent management API. Lampa/TorrServer clients may also authenticate with HTTP Basic auth (arbitrary login, fetchd token as the password); Bearer remains the primary scheme. Documented deviations: unknown hash returns 404 instead of a silent 200 (`get`/`set`/`drop`), and responses use fetchd's `file_stats`/speed fields instead of TorrServer's full status dump.
- Lampa client compatibility (connection check, player stats, resume): `POST /settings {"action":"get"}` answers a nominal settings object whose `CacheSize` field Lampa's connection check requires (fetchd has no configurable io-cache; the value is the TorrServer default constant). `POST /cache {"action":"get","hash":...}` answers reader-safe empty `Readers`/`Pieces` containers plus capacity/filled from torrent progress (no piece-cache layer to report). `POST /viewed` (`set`/`list`/`rem`) persists resume positions in `<state-dir>/viewed.json`. `GET /stream` accepts `preload` like `play`. Peer-count fields (`active_peers`/`total_peers`/`connected_seeders`) are absent because librqbit does not expose them; Lampa renders zeros.
- TorrServer m3u playlists: `GET /playlist?hash=<hash>[&index=N][&fromlast]` and `GET /playlistall/all.m3u` return `audio/x-mpegurl` listings with one `#EXTINF` entry per media file (TorrServer's media-extension whitelist: video/audio/subtitles; other files are skipped), linking to `/stream/<name>?link=<hash>&index=<id>&play`. `GET /stream/<name>.m3u?link=<hash>&m3u` returns the playlist instead of bytes (used by playlistall links). Unknown hash → 404, missing hash → 400. Documented deviations: no ETag on playlists, and TorrServer's input-slave namesake merging (external audio/subtitle tracks folded under a video entry) is not implemented — subtitles are listed as regular entries.
- Seed mode (`seed:true` / `?seed=1`): files already present in the torrent root are hash-checked and seeded locally without peers (librqbit overwrite semantics; mismatching pieces are re-downloaded). CLI: `fetchctl seed --file <torrent>`. `/stream` auto-add never uses seed mode. ETag on `/play`; idle TTL eviction (`FETCHD_TORRENT_IDLE_TTL_SECS`, default 1800) with active-stream tracking.
- Background throttle while playing: with an active reader, at most `FETCHD_BG_INFLIGHT_CAP` background pieces (outside the reader's band) are in flight at once, so bulk traffic follows playback instead of racing the stream for peers and bandwidth. Default 8; `0` disables the cap (unlimited background). The cap is inactive while no reader is active, and pieces serving the active stream are never gated.
- `POST /torrent/import {"site","url"}` fetches a `.torrent` from an allowlisted tracker site (rutracker, rutor, rustorka, nnmclub) using the owner's installed cookie session (see docs/tracker-accounts.md). Cookies are attached only for the exact requested host; the SSRF source policy applies unchanged. Missing daemon state dir or account returns 404/501.
- CLI: `fetchctl accounts install --site <s> --file <cookies> --state-dir <d>`, `fetchctl accounts list --state-dir <d>`, `fetchctl import --site <s> --url <u>`, `fetchctl seed --file <torrent>`.
- No arbitrary filesystem access, token disclosure or unrestricted remote URL access.
- Isolated integration tests before production installation.
- Production publication fencing, shutdown bounds and retry policy remain acceptance gates.

### Trusted-agent mode and SSRF policy
In explicit trusted-agent mode (`FETCHD_NETWORK_MODE=trusted-agent`), expected_size and sha256 may be omitted.
A completed download without an expected SHA256 is not source-authenticated.
The transport computes a local digest; job detail exposes persisted computed_sha256. Unknown-size downloads use sequential
transport. Interrupted downloads without an expected digest restart safely.

Credential providers: besides the built-in `FETCHD_HF_TOKEN_FILE`/`FETCHD_GITHUB_TOKEN_FILE` token files, an optional per-host store can be enabled with `FETCHD_CREDENTIALS_DIR`. Each entry is `<dir>/<host>.json` containing `{"type":"bearer"|"basic","username":...,"token":...}` (`username` required for basic). The store is HTTPS-only, ignores URLs with embedded credentials, requires a private user-owned directory (`0o700`) and private single-linked files (`0o600`, at most 8 KiB), and fails closed on unsafe directories or documents. Tokens are never logged.

Trusted-agent allows public `http(s)` sources but denies loopback, private, link-local, CGNAT and cloud-metadata targets by default, both at admission (`allowed_source`), after DNS resolution (`SafeDnsResolver`) and across redirects (`redirect_allowed`; HTTPS downgrade and credential-host escapes stay blocked). Explicitly allow internal hosts with a comma-separated `FETCHD_ALLOWED_SOURCE_HOSTS` (exact host match, e.g. `127.0.0.1,localhost`); resolved addresses are still checked unless the host is explicitly listed. Non-trusted mode keeps its legacy `http://127.0.0.1:<port>` fixture-only policy.
