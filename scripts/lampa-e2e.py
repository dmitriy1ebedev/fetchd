#!/usr/bin/env python3
"""Autonomous end-to-end acceptance of the Lampa client flow against the
fetchd Lampa stand, via the LAN proxy (same path the TV uses).

Flow mirrors Lampa's torserver client contract:
  connected() -> POST /settings {action:get}      (requires CacheSize)
  add          -> POST /torrent/upload?seed=1     (legal synthetic fixture,
                  files pre-placed; magnet+DHT resolution is covered by unit
                  tests and needs live peers)
  files        -> POST /torrents {action:get}     (poll until complete)
  stream       -> GET /stream/<name>?link=&index=1&play   (byte-exact)
  resume       -> POST /viewed set/list/rem
  stats panel  -> POST /cache {action:get, hash}

Exit 0 only if every step passes. No credentials involved (anonymous stand).
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.environ.get("LAMPA_E2E_BASE", "http://127.0.0.1:8091")
FIXTURE_NAME = "lampa-e2e.mkv"
STAND_TORRENT_ROOT = os.environ.get(
    "LAMPA_E2E_TORRENT_ROOT", os.path.expanduser("~/fetchd-lampa/torrents")
)
PIECE = 65536
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

# Optional bearer auth: authenticated stands (e.g. the systemd unit in a VM)
# require "Authorization: Bearer <token>"; the anonymous Lampa stand does not.
TOKEN = os.environ.get("LAMPA_E2E_TOKEN", "").strip()

def auth_headers(extra=None):
    h = dict(extra or {})
    if TOKEN:
        h["Authorization"] = f"Bearer {TOKEN}"
    return h

failures = []


def step(name, ok, detail=""):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not ok:
        failures.append(name)


def be_int(n):
    return f"i{n}e".encode()


def bencode_bytes(b):
    return str(len(b)).encode() + b":" + b


def build_torrent(data: bytes, piece: int):
    pieces = b"".join(
        hashlib.sha1(data[i : i + piece]).digest() for i in range(0, len(data), piece)
    )
    info = (
        b"d"
        + b"6:length" + be_int(len(data))
        + b"4:name" + bencode_bytes(FIXTURE_NAME.encode())
        + b"12:piece length" + be_int(piece)
        + b"6:pieces" + str(len(pieces)).encode() + b":" + pieces
        + b"e"
    )
    meta = b"d4:info" + info + b"e"
    info_hash = hashlib.sha1(info).hexdigest()
    magnet = f"magnet:?xt=urn:btih:{info_hash.upper()}&dn={FIXTURE_NAME}"
    return meta, info_hash, magnet


def post_json(path, obj):
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(obj).encode(),
        headers=auth_headers({"content-type": "application/json"}),
        method="POST",
    )
    with OPENER.open(req, timeout=15) as r:
        return r.status, json.loads(r.read().decode())


def main():
    # deterministic legal synthetic content: sha256 chain, 2 MiB
    data = b"".join(
        hashlib.sha256(i.to_bytes(4, "little")).digest() for i in range(65536)
    )
    meta, info_hash, magnet = build_torrent(data, PIECE)

    # 1. connected() — Lampa refuses unless CacheSize is present
    try:
        status, settings = post_json("/settings", {"action": "get"})
        step("connected: /settings get", status == 200 and "CacheSize" in settings,
             f"CacheSize={settings.get('CacheSize')}")
    except Exception as e:
        step("connected: /settings get", False, str(e))
        return finish()

    # pre-place data exactly as an owner would drop it, then seed-upload
    with open(f"{STAND_TORRENT_ROOT}/{FIXTURE_NAME}", "wb") as f:
        f.write(data)
    boundary = "----fce2eb5e9d3a"
    body = (
        f"--{boundary}\r\n"
        f'content-disposition: form-data; name="file"; filename="{FIXTURE_NAME}.torrent"\r\n'
        f"content-type: application/x-bittorrent\r\n\r\n"
    ).encode() + meta + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        BASE + "/torrent/upload?seed=1",
        data=body,
        headers=auth_headers({"content-type": f"multipart/form-data; boundary={boundary}"}),
        method="POST",
    )
    try:
        with OPENER.open(req, timeout=30) as r:
            payload = json.loads(r.read().decode())
        added = payload[0] if isinstance(payload, list) and payload else (
            payload if isinstance(payload, dict) else {}
        )
        step("add: seed upload accepted", added.get("hash") == info_hash,
             f"hash={str(added.get('hash', '?'))[:12]}…")
    except Exception as e:
        step("add: seed upload accepted", False, str(e))
        return finish()

    # 2. files polling until torrent complete (Lampa waits for file_stats)
    complete = False
    last = {}
    for _ in range(60):
        status, listing = post_json("/torrents", {"action": "list"})
        entries = listing if isinstance(listing, list) else []
        last = next((e for e in entries if e.get("hash") == info_hash), {})
        if last.get("file_stats") and last.get("loaded_size", 0) >= last.get("torrent_size", 0) > 0:
            complete = True
            break
        time.sleep(1)
    step("files: get until complete", complete,
         f"loaded={last.get('loaded_size')}/{last.get('torrent_size')} "
         f"stat={last.get('stat_string')} files={len(last.get('file_stats', []))}")
    if not complete:
        return finish()

    # 3. stream — Lampa opens /stream/<name>?link=<hash>&index=1&play
    url = f"{BASE}/stream/{FIXTURE_NAME}?link={info_hash}&index=1&play"
    try:
        req = urllib.request.Request(url, headers=auth_headers())
        with OPENER.open(req, timeout=60) as r:
            got = r.read()
        step("stream: byte-exact full body", got == data, f"{len(got)} bytes")
    except Exception as e:
        step("stream: byte-exact full body", False, str(e))

    # 3b. range read (players seek; TorrServer-style clients rely on 206)
    try:
        req = urllib.request.Request(url, headers=auth_headers({"Range": "bytes=1048576-1049600"}))
        with OPENER.open(req, timeout=30) as r:
            part = r.read()
            code = r.status
        ok = part == data[1048576:1049601]
        step("stream: range seek", ok and code == 206, f"status={code} len={len(part)}")
    except urllib.error.HTTPError as e:
        step("stream: range seek", False, f"HTTP {e.code}")
    except Exception as e:
        step("stream: range seek", False, str(e))

    # 3c. preload alias (Lampa preloads before play)
    try:
        req = urllib.request.Request(
            f"{BASE}/stream/{FIXTURE_NAME}?link={info_hash}&index=1&preload",
            headers=auth_headers({"Range": "bytes=0-15"}),
        )
        with OPENER.open(req, timeout=30) as r:
            head = r.read()
        step("stream: preload alias", head == data[:16])
    except Exception as e:
        step("stream: preload alias", False, str(e))

    # 4. resume — viewed set/list/rem roundtrip
    try:
        post_json("/viewed", {"action": "set", "hash": info_hash, "file_index": 1, "timecode": 61.5})
        _, listed = post_json("/viewed", {"action": "list"})
        entry = next((e for e in listed if e.get("hash") == info_hash), None)
        post_json("/viewed", {"action": "rem", "hash": info_hash})
        _, after = post_json("/viewed", {"action": "list"})
        gone = not any(e.get("hash") == info_hash for e in after)
        step("resume: viewed set/list/rem",
             entry is not None and abs(entry.get("timecode", 0) - 61.5) < 0.01 and gone)
    except Exception as e:
        step("resume: viewed set/list/rem", False, str(e))

    # 5. player stats panel — /cache must be reader-safe
    try:
        status, cache = post_json("/cache", {"action": "get", "hash": info_hash})
        step("stats: /cache reader-safe",
             status == 200 and cache.get("Readers") == [] and cache.get("Pieces") == {}
             and cache.get("Hash") == info_hash,
             f"filled={cache.get('Filled')}/{cache.get('Capacity')}")
    except Exception as e:
        step("stats: /cache reader-safe", False, str(e))

    # 5b. m3u playlists (TorrServer compatibility)
    try:
        req = urllib.request.Request(f"{BASE}/playlist?hash={info_hash}", headers=auth_headers())
        with OPENER.open(req, timeout=15) as r:
            playlist = r.read().decode()
        step("playlist: media-only m3u",
             playlist.startswith("#EXTM3U")
             and f"/stream/{FIXTURE_NAME}?link={info_hash}&index=1&play" in playlist)
    except Exception as e:
        step("playlist: media-only m3u", False, str(e))
    try:
        req = urllib.request.Request(f"{BASE}/playlistall/all.m3u", headers=auth_headers())
        with OPENER.open(req, timeout=15) as r:
            allm3u = r.read().decode()
        step("playlistall: bundled m3u",
             allm3u.startswith("#EXTM3U") and f"link={info_hash}&m3u&fn=file.m3u" in allm3u)
    except Exception as e:
        step("playlistall: bundled m3u", False, str(e))

    # cleanup: unregister so the stand stays tidy for the TV test
    try:
        post_json("/torrents", {"action": "rem", "hash": info_hash})
    except Exception:
        pass
    return finish()


def finish():
    if failures:
        print(f"E2E RESULT: FAIL ({len(failures)}): {', '.join(failures)}")
        sys.exit(1)
    print("E2E RESULT: PASS (all steps)")
    sys.exit(0)


if __name__ == "__main__":
    main()
