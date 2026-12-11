#!/usr/bin/env bash
# Runs the same workload directly against the mock upstream and through the gateway, at several concurrency
# levels, and stores one JSON summary per run in bench/results/.
#
#   GATEWAY=http://10.0.0.11:8080 MOCK=http://10.0.0.12:9001 ./bench/run-matrix.sh
#
# The gateway side uses the model alias "mock-a-only" (one deployment, the same mock as the direct run), so the
# difference between the two runs is exactly the gateway's overhead.
set -euo pipefail

GATEWAY=${GATEWAY:-http://localhost:8080}
MOCK=${MOCK:-http://localhost:9001}
KEY=${KEY:-sk-relaygate-demo}
DURATION=${DURATION:-60s}
RAMPUP=${RAMPUP:-15s}
LEVELS=${LEVELS:-"500 1000 2000 5000 10000"}
JAR=${JAR:-loadgen/target/relaygate-loadgen.jar}
OUT=bench/results/$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"

for c in $LEVELS; do
  echo "=== direct  c=$c"
  java -Xmx4g -jar "$JAR" --url "$MOCK/v1/chat/completions" --model mock-gpt \
       --concurrency "$c" --duration "$DURATION" --rampup "$RAMPUP" --out "$OUT/direct-c$c.json" | tail -6
  sleep 10
  echo "=== gateway c=$c"
  java -Xmx4g -jar "$JAR" --url "$GATEWAY/v1/chat/completions" --key "$KEY" --model mock-a-only \
       --concurrency "$c" --duration "$DURATION" --rampup "$RAMPUP" --out "$OUT/gateway-c$c.json" | tail -6
  sleep 10
done

echo "results in $OUT"
