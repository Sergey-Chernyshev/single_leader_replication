#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

NODES="${NODES:-n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003}"
LEADER="${LEADER:-n1}"
THREADS="${THREADS:-2}"
TOTAL_OPS="${TOTAL_OPS:-5000}"
WARMUP_OPS="${WARMUP_OPS:-1000}"
REPEATS="${REPEATS:-5}"
SLEEP_SEC="${SLEEP_SEC:-10}"
RAW_OUT="${RAW_OUT:-benchmarks/results_averaged_raw.csv}"
SUMMARY_OUT="${SUMMARY_OUT:-benchmarks/results_averaged_summary.csv}"
PLOTS_OUT="${PLOTS_OUT:-benchmarks/plots_avg}"
WARMUP_OUT="${WARMUP_OUT:-/tmp/single_leader_replication_warmup.csv}"

declare -a SCENARIOS=(
  "SYNC|1||0.8"
  "SYNC|1||0.2"
  "SYNC|2||0.8"
  "SYNC|2||0.2"
  "SYNC|3||0.8"
  "SYNC|3||0.2"
  "ASYNC|1||0.8"
  "ASYNC|1||0.2"
  "ASYNC|2||0.8"
  "ASYNC|2||0.2"
  "ASYNC|3||0.8"
  "ASYNC|3||0.2"
  "SEMI_SYNC|3|1|0.8"
  "SEMI_SYNC|3|1|0.2"
)

mode_to_cli() {
  local mode="$1"
  case "$mode" in
    SYNC) echo "sync" ;;
    ASYNC) echo "async" ;;
    SEMI_SYNC) echo "semi-sync" ;;
    *)
      echo "Unknown mode: $mode" >&2
      exit 1
      ;;
  esac
}

run_gradle_benchmark() {
  local args="$1"
  ./gradlew --console=plain bootRun --args="$args"
}

echo "Preparing output files..."
rm -f "$RAW_OUT" "$SUMMARY_OUT" "$WARMUP_OUT"
mkdir -p "$(dirname "$RAW_OUT")" "$PLOTS_OUT"

scenario_count="${#SCENARIOS[@]}"
echo "Scenario count: $scenario_count"
echo "Repeats per scenario: $REPEATS (plus 1 warmup)"
echo "Raw output: $RAW_OUT"
echo "Summary output: $SUMMARY_OUT"
echo "Plots output dir: $PLOTS_OUT"

for i in "${!SCENARIOS[@]}"; do
  IFS="|" read -r mode rf k put_ratio <<< "${SCENARIOS[$i]}"
  cli_mode="$(mode_to_cli "$mode")"

  common_args="benchmark --nodes $NODES --leader $LEADER --mode $cli_mode --rf $rf --threads $THREADS --putRatio $put_ratio"
  if [[ -n "$k" ]]; then
    common_args="$common_args --k $k"
  fi

  echo
  echo "[$((i + 1))/$scenario_count] Scenario mode=$mode rf=$rf k=${k:-null} putRatio=$put_ratio"
  echo "Warmup run..."
  run_gradle_benchmark "$common_args --totalOps $WARMUP_OPS --output $WARMUP_OUT" >/dev/null

  for ((rep = 1; rep <= REPEATS; rep++)); do
    echo "Measured run $rep/$REPEATS..."
    run_gradle_benchmark "$common_args --totalOps $TOTAL_OPS --output $RAW_OUT"
    if (( rep < REPEATS )) || (( i + 1 < scenario_count )); then
      sleep "$SLEEP_SEC"
    fi
  done
done

echo
echo "Building aggregated summary and plots..."
python3 benchmarks/plot_averaged_results.py \
  --input "$RAW_OUT" \
  --summary "$SUMMARY_OUT" \
  --out-dir "$PLOTS_OUT"

echo "Done."
echo "Raw CSV: $RAW_OUT"
echo "Summary CSV: $SUMMARY_OUT"
echo "Plots dir: $PLOTS_OUT"
