#!/usr/bin/env python3
"""Inclusive time by the frames of perf-<window>.folded: inclusive.py <folded> [<regex of frames>] [<how many>].

By default the frames ventus_* and weatherd; each frame counts once per stack."""
import collections
import re
import sys

tot = 0; inc = collections.Counter()
pat = re.compile(sys.argv[2] if len(sys.argv) > 2 else r"ventus_|weatherd::")
for line in open(sys.argv[1]):
    stack, n = line.rsplit(" ", 1); n = int(n); tot += n
    seen = set()
    for f in stack.split(";"):
        if pat.search(f) and f not in seen:
            seen.add(f); inc[f] += n
for f, n in inc.most_common(int(sys.argv[3]) if len(sys.argv) > 3 else 30):
    print(f"{100*n/tot:6.2f}% {f[:150]}")
