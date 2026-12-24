#!/bin/bash
set -euo pipefail
umask 077
D=${FETCHD_HOME:-$HOME/AI-Server/fetchd}
S=${1:?verified release directory required}
LABEL=${FETCHD_LABEL:-local.ai.fetchd}
DOMAIN=gui/$(id -u)
PORT=${FETCHD_PORT:-8765}
PLIST=${FETCHD_PLIST:-$HOME/Library/LaunchAgents/$LABEL.plist}
test -f "$PLIST"
mkdir "$D/.upgrade-lock" || exit 1
trap 'rmdir "$D/.upgrade-lock"' EXIT
B=$(mktemp -d "$D/.upgrade.XXXXXXXX")
mkdir "$B/old" "$B/new"
for n in fetch fetchd fetchctl fetch-api fetch-tui; do
 grep -Eq "^[0-9a-fA-F]{64} [ *]$n$" "$S/SHA256SUMS"; test -x "$S/$n"; test -x "$D/bin/$n"; cp -p "$D/bin/$n" "$B/old/$n"; install -m 755 "$S/$n" "$B/new/$n"
done
for n in fetch fetchd fetchctl fetch-api fetch-tui; do grep -E "^[0-9a-fA-F]{64} [ *]$n$" "$S/SHA256SUMS"; done > "$B/new/SHA256SUMS"
(cd "$B/new"; shasum -a 256 -c SHA256SUMS)
adapters=0
if test -f "$S/fetchd-webkit"; then
 adapters=1
 test -d "$D/adapters/browser/node_modules"
 mkdir "$B/new/adapters"
 install -m 755 "$S/fetchd-webkit" "$B/new/adapters/fetchd-webkit"
 cp -R "$S/adapters/browser" "$B/new/adapters/browser"
 for n in fetchd-webkit adapters/browser/browser.mjs adapters/browser/cli.mjs adapters/browser/package.json adapters/browser/package-lock.json adapters/browser/test.mjs; do
  grep -E "^[0-9a-fA-F]{64} [ *]$n$" "$S/SHA256SUMS"
 done > "$B/adapter-sums"
 mkdir "$B/verify"
 ln -s "$B/new/adapters/fetchd-webkit" "$B/verify/fetchd-webkit"
 ln -s "$B/new/adapters" "$B/verify/adapters"
 (cd "$B/verify"; shasum -a 256 -c "$B/adapter-sums")
 cmp "$D/adapters/browser/package-lock.json" "$B/new/adapters/browser/package-lock.json"
 cp -R "$D/adapters/browser/node_modules" "$B/new/adapters/browser/node_modules"
 (cd "$B/new/adapters/browser"; /opt/homebrew/bin/node --check cli.mjs; /opt/homebrew/bin/node --check browser.mjs)
fi
changed=0
rollback(){ rc=$?; trap - EXIT; if [ "$changed" = 1 ]; then launchctl bootout "$DOMAIN/$LABEL" 2>/dev/null || true; if test -d "$B/old/adapters"; then if test -e "$D/adapters"; then mv "$D/adapters" "$B/failed-adapters"; fi; mv "$B/old/adapters" "$D/adapters"; fi; for n in fetch fetchd fetchctl fetch-api fetch-tui; do cp -p "$B/old/$n" "$D/bin/$n.rollback"; mv -f "$D/bin/$n.rollback" "$D/bin/$n"; done; launchctl bootout "$DOMAIN/$LABEL" 2>/dev/null || true; launchctl bootstrap "$DOMAIN" "$PLIST" || true; fi; rmdir "$D/.upgrade-lock"; exit "$rc"; }
trap rollback EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
# Stop launchd supervision before replacement; SIGTERM drains the scheduler.
# Require an explicit isolated/production service plist for deterministic restart.
PLIST=${FETCHD_PLIST:-$HOME/Library/LaunchAgents/$LABEL.plist}
test -f "$PLIST"
changed=1
launchctl bootout "$DOMAIN/$LABEL"
for i in $(seq 1 60); do if "$D/bin/fetchd" --state-dir "$D/state" --check >/dev/null 2>&1; then break; fi; sleep 1; done
"$D/bin/fetchd" --state-dir "$D/state" --check
changed=1
for n in fetch fetchd fetchctl fetch-api fetch-tui; do mv -f "$B/new/$n" "$D/bin/$n"; done
if test "$adapters" = 1; then mv "$D/adapters" "$B/old/adapters"; mv "$B/new/adapters" "$D/adapters"; fi
launchctl bootstrap "$DOMAIN" "$PLIST"
for i in $(seq 1 30); do if "$D/bin/fetchctl" --port "$PORT" --token-file "$D/token" status >/dev/null 2>&1; then changed=0; echo UPGRADE_HEALTH_PASS; exit 0; fi; sleep 1; done
exit 1
