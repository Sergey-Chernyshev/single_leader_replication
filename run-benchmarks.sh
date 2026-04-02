#!/bin/bash
set -e

APP=build/install/single_leader_replication/bin/single_leader_replication
OUTPUT=benchmarks/results.csv
NODES_STR="node-1=127.0.0.1:9401,node-2=127.0.0.1:9402,node-3=127.0.0.1:9403,node-4=127.0.0.1:9404,node-5=127.0.0.1:9405,node-6=127.0.0.1:9406,node-7=127.0.0.1:9407,node-8=127.0.0.1:9408,node-9=127.0.0.1:9409,node-10=127.0.0.1:9410"

# Build
echo "Building..."
./gradlew installDist -q

# Kill old nodes
pkill -f "single_leader_replication" 2>/dev/null || true
sleep 2

# Start 10 nodes
echo "Starting 10 nodes..."
for i in $(seq 1 10); do
    PORT=$((9400 + i))
    $APP node --nodeId node-$i --port $PORT > /tmp/bench-node-$i.log 2>&1 &
done
sleep 3

# Verify
RUNNING=0
for i in $(seq 1 10); do
    PORT=$((9400 + i))
    lsof -i :$PORT -t >/dev/null 2>&1 && RUNNING=$((RUNNING + 1))
done
echo "$RUNNING/10 nodes running"

if [ "$RUNNING" -lt 10 ]; then
    echo "ERROR: Not all nodes started"
    exit 1
fi

# Remove old results
rm -f "$OUTPUT"

run_bench() {
    local DESC="$1"
    shift
    echo ""
    echo "=== $DESC ==="
    $APP benchmark --nodes "$NODES_STR" --leader node-1 --output "$OUTPUT" "$@"
    sleep 3  # let ports recycle
}

# Part A: Topology comparison (6 runs)
# totalOps=20000, threads=16, keySpace=10000

run_bench "A1: MULTI mesh putRatio=0.8" \
    --clusterMode multi --topology mesh --mode async --rf 1 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

run_bench "A2: MULTI mesh putRatio=0.2" \
    --clusterMode multi --topology mesh --mode async --rf 1 \
    --threads 16 --putRatio 0.2 --totalOps 20000 --keySpace 10000

run_bench "A3: MULTI ring putRatio=0.8" \
    --clusterMode multi --topology ring --mode async --rf 1 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

run_bench "A4: MULTI ring putRatio=0.2" \
    --clusterMode multi --topology ring --mode async --rf 1 \
    --threads 16 --putRatio 0.2 --totalOps 20000 --keySpace 10000

run_bench "A5: MULTI star putRatio=0.8" \
    --clusterMode multi --topology star --mode async --rf 1 --starCenter node-5 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

run_bench "A6: MULTI star putRatio=0.2" \
    --clusterMode multi --topology star --mode async --rf 1 --starCenter node-5 \
    --threads 16 --putRatio 0.2 --totalOps 20000 --keySpace 10000

# Part B: Conflict intensity (2 runs)
# topology=mesh, putRatio=1.0, threads=32

run_bench "B1: MULTI mesh putRatio=1.0 keySpace=5 (high conflict)" \
    --clusterMode multi --topology mesh --mode async --rf 1 \
    --threads 32 --putRatio 1.0 --totalOps 20000 --keySpace 5

run_bench "B2: MULTI mesh putRatio=1.0 keySpace=10000 (low conflict)" \
    --clusterMode multi --topology mesh --mode async --rf 1 \
    --threads 32 --putRatio 1.0 --totalOps 20000 --keySpace 10000

# Part C: Single-leader vs Multi-leader (4 runs)
# threads=16, putRatio=0.8, keySpace=10000

run_bench "C1: SINGLE async RF=1" \
    --clusterMode single --mode async --rf 1 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

run_bench "C2: SINGLE sync RF=3" \
    --clusterMode single --mode sync --rf 3 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

run_bench "C3: MULTI mesh (for comparison)" \
    --clusterMode multi --topology mesh --mode async --rf 1 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

run_bench "C4: MULTI star (for comparison)" \
    --clusterMode multi --topology star --mode async --rf 1 --starCenter node-5 \
    --threads 16 --putRatio 0.8 --totalOps 20000 --keySpace 10000

echo ""
echo "=== All 12 benchmarks complete ==="
echo "Results saved to: $OUTPUT"
cat "$OUTPUT"

# Kill nodes
pkill -f "single_leader_replication" 2>/dev/null || true
