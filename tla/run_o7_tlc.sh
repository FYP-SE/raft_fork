#!/usr/bin/env bash
# O7 (heirraft-isr) TLA+ checks, one command, no interaction needed.
# Usage (from raft_fork/tla):  nohup ./run_o7_tlc.sh > o7_run.log 2>&1 &
# Env: HEAP (default 24g), WORKERS (default: nproc - 2), CAP_HOURS per BFS run (default 12).
# Output: o7_results/<run>.out (full TLC output) and o7_results/SUMMARY.txt.
set -u
cd "$(dirname "$0")"
HEAP=${HEAP:-24g}
WORKERS=${WORKERS:-$(( $(nproc) > 3 ? $(nproc) - 2 : 1 ))}
CAP=$(( ${CAP_HOURS:-12} * 3600 ))
JARS=${JARS:-$HOME/tools/tla}
OUT=o7_results
mkdir -p "$JARS" "$OUT"

command -v java >/dev/null || { echo "java not found (need JDK 11+)"; exit 1; }
[ -f "$JARS/tla2tools.jar" ] || curl -sSfL -o "$JARS/tla2tools.jar" \
  https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
[ -f "$JARS/CommunityModules-deps.jar" ] || curl -sSfL -o "$JARS/CommunityModules-deps.jar" \
  https://github.com/tlaplus/CommunityModules/releases/latest/download/CommunityModules-deps.jar

TLC="java -XX:+UseParallelGC -Xmx$HEAP -cp $JARS/tla2tools.jar:$JARS/CommunityModules-deps.jar tlc2.TLC"
META=$(mktemp -d)

summ() {  # name file
  local r
  if grep -q "is violated" "$2"; then r="VIOLATION: $(grep -m1 'is violated' "$2")"
  elif grep -q "No error has been found" "$2"; then r="COMPLETE, no error"
  elif grep -q "^Error" "$2"; then r="TLC ERROR: $(grep -m1 '^Error' "$2")"
  else r="NOT FINISHED (cap or killed)"; fi
  printf '%-28s %s | %s | %s\n' "$1" "$r" \
    "$(grep -E 'distinct states found' "$2" | tail -1 | sed 's/^.*: //')" \
    "$(grep -E 'depth of the complete state graph' "$2" | tail -1)" >> "$OUT/SUMMARY.txt"
}

echo "host $(hostname) start $(date -Is) heap $HEAP workers $WORKERS cap ${CAP}s" > "$OUT/SUMMARY.txt"
echo "raft_fork $(git rev-parse --short HEAD 2>/dev/null) dirty=$(git status --porcelain . | wc -l)" >> "$OUT/SUMMARY.txt"

# 1. Witness traces (seconds each).
for plan in naive5 gap3; do for mode in naive doc strict; do
  n=witness_${plan}_${mode}
  $TLC -workers 1 -metadir "$META/$n" -config MCheirWitness_${plan}_${mode}.cfg MCheirWitness.tla > "$OUT/$n.out" 2>&1
  summ "$n" "$OUT/$n.out"
done; done

# 2. Exhaustive BFS from the mid-run state, 3 servers. strict first (the candidate rule).
# naive is skipped by default: already found a violation on the laptop
# (2026-11-30, depth 26). Override with BFS_MODES="strict doc naive".
for mode in ${BFS_MODES:-strict doc}; do
  n=bfs_mid_${mode}
  timeout "$CAP" $TLC -workers "$WORKERS" -metadir "$META/$n" -config MCheir_${mode}_mid.cfg MCetcdraft.tla > "$OUT/$n.out" 2>&1
  summ "$n" "$OUT/$n.out"
done

rm -f MCetcdraft_TTrace_* MCheirWitness_TTrace_*
rm -rf "$META"
echo "end $(date -Is)" >> "$OUT/SUMMARY.txt"
