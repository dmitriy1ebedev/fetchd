# Tracker account store — cookie-file based authenticated .torrent fetching

Status: design recorded. Store implementation next (RED first).

## Purpose

Owner request 2027-01-01 (m:8441, m:8447): pick up seeds/peers from
authenticated torrent trackers (rutracker, rutor, rustorka, nnmclub and
similar). Trackers require a logged-in account to expose some torrents.
fetchd must fetch such .torrent files with a session the owner supplied.

## Decision: cookie files, not credential handling

- The owner logs in via a normal browser and exports the session as a
  Netscape-format cookie file (browser extensions or manual export).
- fetchd stores cookie files per tracker site under the daemon state dir
  with the same hardening as the token file: 0600, nlink == 1, size cap.
- fetchd never collects, stores or transmits passwords; no login-form
  automation and no anti-bot bypass (matches Auth Broker policy, ROADMAP).
- Only allowlisted hosts receive cookies; cookies are never sent to any
  other host and never logged.

## Store layout

- `<state-dir>/accounts/<site>.cookies` — Netscape cookie file, 0600.
- Validation on read: file size <= 256 KiB, mode & 0o077 == 0, nlink == 1.
- `accounts list` / `accounts set <site> <file>` CLI and API helpers.
- Site names are allowlisted identifiers (letters/digits/-/_), max 64 chars.

## Fetch policy

- New experimental route: `POST /torrent/import` with `{"site": "...", "url": "..."}`.
- URL must be http(s), host must match the site's allowlist entry
  (e.g. rutracker.org / rusttracker.org / rutor.info ...), and the generic
  source policy still applies (post-DNS check, redirects, 8 MiB cap).
- Request is sent with the site cookie jar; response must be <= 8 MiB and
  pass into the existing metainfo path (`core.add_metainfo`).
- No cookies on redirect to a non-allowlisted host (reqwest cookie jar is
  per-domain by default; redirects still go through redirect_policy).

## Site allowlist (initial, owner order: rutracker first)

| site | hosts |
|---|---|
| rutracker | rutracker.org, rust-tracker.com, rutracker.net |
| rutor | rutor.info, rutor.re, rutor.org (mirror set to be verified live) |
| rustorka | rustorka.com |
| nnmclub | nnm-club.me, nnmclub.to |

Hosts marked "to be verified live" before first real use; mirror domains
change frequently. Real download tests only with the owner's account and
legal content; tests in-repo stay offline (fixture servers).

## Next steps

1. RED: tests for cookie file validation, allowlist resolution, import route.
2. GREEN: accounts module + route + CLI wiring.
3. Live verification of mirror domains with owner-supplied cookies (manual).
