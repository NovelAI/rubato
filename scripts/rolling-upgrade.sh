#!/usr/bin/env bash
# Rolling upgrade and rollback test on one machine.
#
#   scripts/rolling-upgrade.sh OLD_REF [NEW_REF]
#
# Builds rubato at OLD_REF and at NEW_REF (default: the working tree), runs a
# three-node cluster on one data directory, and replaces the nodes one at a
# time with SIGTERM and a restart on the other binary while rubato-bench
# pushes to every node. After each scenario, `rubato-bench query --strict`
# checks that every acknowledged trace of each load is found.
#
# Each roll replaces n3 and n1 with SIGTERM and crashes n2 with SIGKILL, so a
# node of the other version adopts n2's directory and replays its WAL.
#
# 1. Upgrade from OLD to NEW under load: every trace is found.
# 2. Rollback from NEW, writing --segment-format 3, to OLD under load: every
#    trace written since NEW started writing format 3 is found on OLD.
# 3. Rollback from NEW, writing its default format, to OLD: the check must
#    fail while OLD runs when NEW writes a format OLD cannot read (the
#    hazard that docs/operations.md describes under Upgrades), and after rolling
#    forward to NEW every trace of every scenario is found.
#
# Environment: RUBATO_UPGRADE_CACHE (built sources and targets, default
# ~/.cache/rubato-upgrade), RUBATO_UPGRADE_DIR (data and logs, default a new
# temporary directory), RATE (spans per second per node, default 2000),
# LOAD_SECS (seconds of load per scenario, default 40).
set -euo pipefail

OLD_REF=${1:?usage: scripts/rolling-upgrade.sh OLD_REF [NEW_REF]}
NEW_REF=${2:-}
ROOT=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
CACHE=${RUBATO_UPGRADE_CACHE:-$HOME/.cache/rubato-upgrade}
WORK=${RUBATO_UPGRADE_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/rubato-upgrade.XXXXXX")}
RATE=${RATE:-2000}
LOAD_SECS=${LOAD_SECS:-40}
NODES=(n1 n2 n3)
mkdir -p "$CACHE" "$WORK/logs" "$WORK/manifests" "$WORK/queries"
log() { echo "$(date +%H:%M:%S) $*"; }

# build REF: prints the directory with the rubato and rubato-bench binaries.
build() {
  local ref=$1 sha src
  sha=$(git -C "$ROOT" rev-parse --short "$ref^{commit}")
  src=$CACHE/src-$sha
  if [ ! -d "$src" ]; then
    mkdir -p "$src.tmp"
    git -C "$ROOT" archive "$sha" | tar -x -C "$src.tmp"
    mv "$src.tmp" "$src"
  fi
  cargo build --release --locked -p rubato -p rubato-bench --manifest-path "$src/Cargo.toml" --target-dir "$CACHE/target" >&2
  mkdir -p "$CACHE/bin-$sha"
  cp "$CACHE/target/release/rubato" "$CACHE/target/release/rubato-bench" "$CACHE/bin-$sha/"
  echo "$CACHE/bin-$sha"
}
log "building $OLD_REF"
OLD=$(build "$OLD_REF")
if [ -n "$NEW_REF" ]; then
  log "building $NEW_REF"
  NEW=$(build "$NEW_REF")
else
  log "building the working tree"
  cargo build --release -p rubato -p rubato-bench --manifest-path "$ROOT/Cargo.toml" >&2
  NEW=$WORK/bin-new
  mkdir -p "$NEW"
  cp "$ROOT/target/release/rubato" "$ROOT/target/release/rubato-bench" "$NEW/"
fi
BENCH=$NEW/rubato-bench
log "old: $OLD, new: $NEW, work: $WORK"

# Node n<i> has its process in PID[i]; indexed arrays work in bash 3.2 too.
PID=()
http() { echo "127.0.0.1:$((3200 + ${1#n}))"; }
grpc() { echo "127.0.0.1:$((4400 + ${1#n}))"; }

# start NODE BIN_DIR [ARGS...]: starts a node and waits until it is ready.
start() {
  local n=$1 bin=$2
  shift 2
  echo "=== $(date +%H:%M:%S) start $bin $*" >> "$WORK/logs/$n.log"
  RUST_LOG=info "$bin/rubato" --data "$WORK/data" --node "$n" --http "$(http "$n")" --grpc "$(grpc "$n")" \
    --cluster --advertise "$(http "$n")" --heartbeat-ms 500 --idle-secs 5 "$@" >> "$WORK/logs/$n.log" 2>&1 &
  PID[${n#n}]=$!
  for _ in $(seq 1 120); do
    curl -sf "http://$(http "$n")/ready" > /dev/null && return 0
    kill -0 "${PID[${n#n}]}" 2> /dev/null || { log "$n exited during startup; see $WORK/logs/$n.log"; exit 1; }
    sleep 0.5
  done
  log "$n not ready after 60 s"
  exit 1
}

# stop NODE: SIGTERM, and a clean exit within 60 s.
stop() {
  local n=$1 p=${PID[${1#n}]}
  kill -TERM "$p"
  for _ in $(seq 1 120); do
    kill -0 "$p" 2> /dev/null || break
    sleep 0.5
  done
  if kill -0 "$p" 2> /dev/null; then
    log "$n did not stop within 60 s"
    exit 1
  fi
  wait "$p" || { log "$n exited with an error; see $WORK/logs/$n.log"; exit 1; }
  PID[${n#n}]=
}

# adopter NODE: the holder of NODE's newest lease if another node adopted
# the directory, else nothing.
adopter() {
  python3 - "$WORK/data/nodes/$1" << 'PY'
import glob, json, os, sys
leases = sorted(glob.glob(os.path.join(sys.argv[1], "lease.*")))
if leases:
    with open(leases[-1]) as f:
        lease = json.loads(f.read())
    if lease["state"] == "adopted":
        print(lease["holder"])
PY
}

# crash NODE: SIGKILL, and down until another node adopted its directory: the
# lease TTL is 12 heartbeats of 500 ms.
crash() {
  kill -KILL "${PID[${1#n}]}"
  wait "${PID[${1#n}]}" 2> /dev/null || true
  PID[${1#n}]=
  local by=
  for _ in $(seq 1 60); do
    by=$(adopter "$1")
    [ -n "$by" ] && break
    sleep 0.5
  done
  if [ -z "$by" ]; then
    log "no node adopted $1's directory within 30 s of its crash"
    exit 1
  fi
  log "  $by adopted $1's directory"
}

# roll BIN_DIR [ARGS...]: replaces the nodes one at a time, last first, as a
# StatefulSet does. n2 crashes instead of stopping, so that a node of the
# other version adopts its directory and replays its WAL before it returns.
roll() {
  for n in n3 n2 n1; do
    if [ "$n" = n2 ]; then crash "$n"; else stop "$n"; fi
    start "$n" "$@"
    log "  $n now runs $1 ${*:2}"
  done
}

cleanup() {
  for n in "${NODES[@]}"; do
    [ -n "${PID[${n#n}]:-}" ] && kill -TERM "${PID[${n#n}]}" 2> /dev/null || true
  done
  wait 2> /dev/null || true
}
trap cleanup EXIT

# load NAME: pushes to every node for LOAD_SECS in the background; settle waits
# for it. Seeds differ between all loads of a run and between runs, so no load
# repeats another's trace IDs and a check cannot pass on an earlier load's data.
GEN_PIDS=()
LOAD_NO=0
load() {
  GEN_PIDS=()
  LOAD_NO=$((LOAD_NO + 1))
  for n in "${NODES[@]}"; do
    "$BENCH" gen --endpoint "http://$(grpc "$n")" --protocol grpc --rate "$RATE" --duration "${LOAD_SECS}s" \
      --seed "$(( $(date +%s) * 100 + LOAD_NO * 10 + ${n#n} ))" --exporters 4 --manifest "$WORK/manifests/$1-$n" \
      --summary-out "$WORK/manifests/$1-$n.json" > "$WORK/logs/gen-$1-$n.log" 2>&1 &
    GEN_PIDS+=($!)
  done
}

# acked MANIFEST: the number of acknowledged traces in a load's manifest.
acked() {
  python3 -c 'import sqlite3, sys; print(sqlite3.connect(sys.argv[1]).execute("SELECT count(*) FROM traces WHERE acked_ns IS NOT NULL AND failed = 0").fetchone()[0])' "$1"
}

# check LABEL LOAD...: exit status 0 when every acknowledged trace of every
# load is returned by trace ID with all its spans, and sampled correlation,
# user and payment lookups find exactly their traces.
check() {
  local label=$1 ok=0 n
  shift
  for m in "$@"; do
    n=$(acked "$WORK/manifests/$m")
    # TODO: A TRACE WITH ONE FAILED PUSH IS LEFT OUT, ALSO ITS ACKNOWLEDGED
    # SPANS: THE BENCH'S MANIFEST MARKS THE WHOLE TRACE FAILED.
    if [ "$n" -eq 0 ]; then
      log "  $label $m: the load acknowledged no traces"
      ok=1
      continue
    fi
    if "$BENCH" query --target "http://$(http n1)" --manifest "$WORK/manifests/$m" --label "$label-$m-all" \
      --out "$WORK/queries/$label-$m-all.json" --allow-foreign --strict --instances "$n" --count "$n" --concurrency 8 --settle 1s \
      --only trace_v2_recent > "$WORK/queries/$label-$m-all.txt" 2>&1 \
      && "$BENCH" query --target "http://$(http n1)" --manifest "$WORK/manifests/$m" --label "$label-$m" \
        --out "$WORK/queries/$label-$m.json" --allow-foreign --strict --count 20 --settle 1s \
        --only corr_1h,corr_24h,user_id_24h,payment_intent_24h > "$WORK/queries/$label-$m.txt" 2>&1; then
      log "  $label $m: all $n acknowledged traces and every lookup check passed"
    else
      log "  $label $m: checks failed, see $WORK/queries/$label-$m*.txt"
      ok=1
    fi
  done
  return $ok
}

# Waits for the loads, then for their traces to be written to segments.
settle() {
  for p in "${GEN_PIDS[@]}"; do wait "$p" || true; done
  sleep 10
}

FAILED=0
expect() { # DESCRIPTION, then a command that must succeed
  local what=$1
  shift
  if "$@"; then log "PASS $what"; else log "FAIL $what"; FAILED=1; fi
}

log "scenario 1: upgrade under load"
for n in "${NODES[@]}"; do start "$n" "$OLD"; done
load up
sleep $((LOAD_SECS / 3))
roll "$NEW"
settle
expect "every trace written before, during and after the upgrade is found" check after-upgrade up-n1 up-n2 up-n3

log "scenario 2: rollback with --segment-format 3"
roll "$NEW" --segment-format 3
load f3
sleep $((LOAD_SECS / 3))
roll "$OLD"
settle
expect "every trace written while the new version wrote format 3 is found on the old version" check on-old f3-n1 f3-n2 f3-n3

log "scenario 3: rollback without --segment-format 3"
roll "$NEW"
load f4
settle
roll "$OLD"
# Not a gate: a failure here is expected from format 4 segments, and the final
# check after rolling forward finds every trace of every scenario.
if check on-old-f4 f4-n1 f4-n2 f4-n3; then
  log "NOTE the old version reads the new version's segments; this pair has no format hazard"
else
  log "NOTE the old version misses traces, as expected when it cannot read format 4 segments"
fi
roll "$NEW"
sleep 5
expect "after rolling forward, every trace of every scenario is found" check final up-n1 up-n2 up-n3 f3-n1 f3-n2 f3-n3 f4-n1 f4-n2 f4-n3

grep -hE "pushes_failed|spans_acked" "$WORK"/manifests/*.json | tr -d ' ,' | sort | uniq -c | sed 's/^/  pushes: /' || true
log "logs and results in $WORK"
exit $FAILED
