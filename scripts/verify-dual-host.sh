#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ $# -lt 2 ]]; then
  echo "Usage: $0 <bootstrap-a> <bootstrap-b> [partitions=4] [count=200] [mode=healthy|interactive-fault] [seed=0]" >&2
  exit 2
fi

bootstrap_a="$1"
bootstrap_b="$2"
partitions="${3:-4}"
count="${4:-200}"
mode="${5:-healthy}"
seed="${6:-0}"

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
report_dir="build/reports/dual-host/${stamp}"
mkdir -p "$report_dir"

{
  uname -smr
  java -version
  git rev-parse --short HEAD 2>/dev/null || true
} >"${report_dir}/environment.txt" 2>&1

./gradlew --no-daemon :demo:runDualHostVerify --args="--bootstrap-a ${bootstrap_a} --bootstrap-b ${bootstrap_b} --partitions ${partitions} --count ${count} --seed ${seed} --mode ${mode} --report ${report_dir}/events.jsonl"

echo "Dual-host verification report: ${report_dir}/events.jsonl"
