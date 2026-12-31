#!/bin/bash
# Runs one target (tempo or rubato) natively through an identical sequence:
# 12 min of load at 5,000 spans/s with seed 1, the query suite 90 s later
# ("recent"), a flush and 5 min of settling, then the suite again ("settled").
set -euo pipefail
TARGET=$1; B=$2; DUR=${3:-720s}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
R=$ROOT/target/release
rm -rfv "$B" | tail -1; mkdir -p "$B"
HTTP=127.0.0.1:43200; OTLP=127.0.0.1:44317
if [ "$TARGET" = tempo ]; then
  TEMPO_BIN=${TEMPO_BIN:?set TEMPO_BIN to a native tempo binary}
  # The Docker configuration with the ports above, Tempo's default block and
  # compaction sizes, and storage under $B/tempo.
  sed -e "s|http_listen_port: 3200|http_listen_port: 43200|" \
      -e "s|grpc_listen_port: 9095|grpc_listen_port: 49095|" \
      -e "s|endpoint: 0.0.0.0:4317|endpoint: 127.0.0.1:44317|" \
      -e "s|endpoint: 0.0.0.0:4318|endpoint: 127.0.0.1:44318|" \
      -e "/Tempo's default is 500 MB/,/max_block_bytes: 104857600/d" \
      -e "s|max_compaction_objects: 200000|max_compaction_objects: 6000000|" \
      -e "s|/var/tempo|$B/tempo|g" \
      $ROOT/scripts/tempo-local/tempo.yaml > $B/tempo.yaml
  $TEMPO_BIN -config.file=$B/tempo.yaml > $B/server.log 2>&1 &
else
  $R/rubato --data $B/rubato --node local --http $HTTP --grpc $OTLP > $B/server.log 2>&1 &
fi
PID=$!
# Stops only the server this script started: SIGTERM, then SIGKILL after 60 s.
# Tempo 2.8.2 did not exit within 37 minutes of SIGTERM in one run.
stop_server() {
  kill "$PID" 2>/dev/null || return 0
  for _ in $(seq 1 60); do kill -0 "$PID" 2>/dev/null || return 0; sleep 1; done
  echo "server $PID still running 60 s after SIGTERM; sending SIGKILL" >&2
  kill -9 "$PID" 2>/dev/null || true
}
trap stop_server EXIT
ready=0
for i in $(seq 1 60); do curl -sf http://$HTTP/ready > /dev/null && { ready=1; break; }; sleep 1; done
[ "$ready" = 1 ] || { echo "$TARGET did not become ready; see $B/server.log" >&2; exit 1; }
sleep 15
( while kill -0 $PID 2>/dev/null; do echo "$(date +%s) $(ps -o rss= -p $PID) $(ps -o time= -p $PID)" >> $B/rss.txt; sleep 15; done ) &
$R/rubato-bench gen --endpoint http://$OTLP --protocol grpc --rate 5000 --duration $DUR --seed 1 \
  --metrics-url http://$HTTP/metrics --manifest $B/manifest --summary-out $B/gen.json > $B/gen.txt 2>&1
echo "$(date +%s) gen-done" >> $B/rss.txt
sleep 90
$R/rubato-bench query --target http://$HTTP --manifest $B/manifest --label $TARGET-recent --out $B/recent.json > $B/recent.txt 2>&1
echo "$(date +%s) recent-done" >> $B/rss.txt
# Tempo writes its head blocks on /flush; rubato has no such endpoint and
# writes a trace to a segment after 60 s without new spans.
if [ "$TARGET" = tempo ]; then curl -sf -X POST http://$HTTP/flush > /dev/null; fi
sleep 300
$R/rubato-bench query --target http://$HTTP --manifest $B/manifest --label $TARGET-settled --out $B/settled.json > $B/settled.txt 2>&1
echo "$(date +%s) settled-done" >> $B/rss.txt
curl -s http://$HTTP/metrics > $B/metrics.txt
du -sk $B/tempo $B/rubato 2>/dev/null > $B/du.txt || true
stop_server
trap - EXIT
echo "$TARGET done"
