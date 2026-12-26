#!/usr/bin/env bash
# Flame graphs for the perf windows from timeline.txt: flame-<window>.svg and top-<window>.txt (self, by function).
# Needs perf and inferno (cargo install inferno).
set -euo pipefail
R=${1:?results dir}
cd "$R"
grep -E ' perf [a-z0-9]+ (enable|disable)$' timeline.txt | while read -r at _ name what; do
  t=$(date -d "$at" +%s.%N)
  if [ "$what" = enable ]; then echo "$name $t" > ".win-$name"; else
    read -r _ from < ".win-$name"; rm -f ".win-$name"
    perf script -i perf.data --time "$from,$t" 2> "perf-$name.err" > "perf-$name.script"
    inferno-collapse-perf < "perf-$name.script" > "perf-$name.folded"
    inferno-flamegraph --title "weatherd $name" < "perf-$name.folded" > "flame-$name.svg"
    # Self time by the top frame and inclusive time by thread (the first field is the thread name).
    awk '{n=$NF; $NF=""; split($0, f, ";"); top=f[length(f)]; gsub(/ +$/, "", top); self[top]+=n; thr[f[1]]+=n; total+=n}
         END {printf "samples %d\n\n## threads\n", total; for (k in thr) printf "%6.2f%% %s\n", 100*thr[k]/total, k | "sort -rn | head -15";
              close("sort -rn | head -15"); printf "\n## self\n"; for (k in self) printf "%6.2f%% %s\n", 100*self[k]/total, k | "sort -rn | head -40"}' \
      "perf-$name.folded" > "top-$name.txt"
    rm -f "perf-$name.script"
    echo "$name: $(head -1 "top-$name.txt")"
  fi
done
