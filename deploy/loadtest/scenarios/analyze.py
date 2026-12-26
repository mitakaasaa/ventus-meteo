#!/usr/bin/env python3
"""weatherd counters by the phases of a run: stats.csv and stats.md in the results directory.

Phases are from timeline.txt ("S1 start" … "S1 end"), counters are the `* stats` lines of the logs weatherd*.log.
"""
import csv
import glob
import os
import re
import sys
from datetime import datetime

ANSI = re.compile(r"\x1b\[[0-9;]*m")
LINE = re.compile(r"^(\S+Z)\s+(\w+)\s+(\S+?):\s+(.*)$")
FIELD = re.compile(r'(\w+)=("[^"]*"|\S+)')
MILESTONES = (
    "collected periods loaded",
    # Until 20 Dec 2026 three reads, then a single pass: old logs are parsed too.
    "hot state restored",
    "rule windows restored",
    "state restored from database",
    "rules loaded",
    "http api listening",
    "caught up, going live",
    "missed history is filled",
    "collector stops",
)


def when(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def parse(path):
    for raw in open(path, errors="replace"):
        line = ANSI.sub("", raw.rstrip("\n"))
        m = LINE.match(line)
        if not m:
            continue
        at, level, target, rest = m.groups()
        fields = dict(FIELD.findall(rest))
        message = FIELD.sub("", rest).strip()
        yield when(at), level, target, message, fields


def main(results):
    phases = {}
    for line in open(os.path.join(results, "timeline.txt")):
        at, text = line.split(" ", 1)
        m = re.match(r"(S\d|heaptrack|rules\d+) (start|end)", text)
        if m:
            phases.setdefault(m.group(1), {})[m.group(2)] = when(at)
    rows, notes = [], []
    for log in sorted(glob.glob(os.path.join(results, "weatherd*.log"))):
        name = os.path.basename(log)
        first = None
        for at, level, target, message, fields in parse(log):
            first = first or at
            if message.endswith(" stats"):
                rows.append({"log": name, "at": at, "kind": message, **fields})
            elif any(message.startswith(m) for m in MILESTONES):
                extra = " ".join(f"{k}={v}" for k, v in fields.items() if k != "provider")
                notes.append(f"{name} +{(at - first).total_seconds():7.1f} s {message} {extra}")
            elif level in ("WARN", "ERROR"):
                notes.append(f"{name} +{(at - first).total_seconds():7.1f} s {level} {message[:120]} {str(fields)[:200]}")
    keys = sorted({k for r in rows for k in r} - {"log", "at", "kind"})
    with open(os.path.join(results, "stats.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, ["log", "at", "kind", *keys])
        w.writeheader()
        w.writerows(rows)

    def num(r, k):
        try:
            return float(r.get(k, "0").strip('"'))
        except ValueError:
            return 0.0

    out = ["# weatherd counters by phase\n"]
    for phase, span in sorted(phases.items()):
        if "start" not in span or "end" not in span:
            continue
        inside = [r for r in rows if span["start"] < r["at"] <= span["end"]]
        if not inside:
            continue
        out.append(f"## {phase} ({span['start']:%H:%M:%S}–{span['end']:%H:%M:%S})\n")
        proc = [r for r in inside if r["kind"] == "processor stats"]
        wr = [r for r in inside if r["kind"] == "storage writer stats"]
        pub = [r for r in inside if r["kind"] == "mqtt publisher stats"]
        if proc:
            ms = sum(num(r, "period_ms") for r in proc)
            busy = sum(num(r, "batch_us") + num(r, "refresh_us") + num(r, "query_us") for r in proc)
            out.append(
                f"- processor: {len(proc)} periods, batches {sum(num(r, 'batches') for r in proc):.0f}, "
                f"observations {sum(num(r, 'observations') for r in proc):.0f}, events {sum(num(r, 'events') for r in proc):.0f}; "
                f"busy {100 * busy / 1000 / ms:.1f} % of the time (batches {sum(num(r, 'batch_us') for r in proc) / 1000 / ms * 100:.1f} %, "
                f"refresh {sum(num(r, 'refresh_us') for r in proc) / 1000 / ms * 100:.1f} %); "
                f"longest batch {max(num(r, 'batch_max_us') for r in proc) / 1000:.0f} ms, "
                f"refresh {max(num(r, 'refresh_max_us') for r in proc) / 1000:.0f} ms, "
                f"API request {max(num(r, 'query_max_us') for r in proc) / 1000:.0f} ms"
            )
        if wr:
            ms = sum(num(r, "period_ms") for r in wr)
            out.append(
                f"- writer: rows {sum(num(r, 'rows') for r in wr):.0f} ({sum(num(r, 'rows') for r in wr) / ms * 1000:.0f}/s), "
                f"events {sum(num(r, 'events') for r in wr):.0f}, rejected {sum(num(r, 'rejected_rows') for r in wr):.0f}/"
                f"{sum(num(r, 'rejected_events') for r in wr):.0f}, dropped {sum(num(r, 'dropped_rows') for r in wr):.0f}/"
                f"{sum(num(r, 'dropped_events') for r in wr):.0f}; flushes {sum(num(r, 'flushes') for r in wr):.0f}, "
                f"database busy {sum(num(r, 'flush_us') for r in wr) / 1000 / ms * 100:.1f} % of the time, "
                f"longest flush {max(num(r, 'flush_max_us') for r in wr) / 1000:.0f} ms, "
                f"buffered max {max(num(r, 'buffered') for r in wr):.0f}"
            )
        if pub:
            ms = sum(num(r, "period_ms") for r in pub)
            out.append(
                f"- publisher: sent {sum(num(r, 'sent') for r in pub):.0f} ({sum(num(r, 'sent') for r in pub) / ms * 1000:.0f}/s), "
                f"station keys {max(num(r, 'stations') for r in pub):.0f}, rules {max(num(r, 'alerts') for r in pub):.0f}, "
                f"queue max: values {max(num(r, 'queued_values') for r in pub):.0f}, "
                f"states {max(num(r, 'queued_alerts') for r in pub):.0f}, events {max(num(r, 'queued_events') for r in pub):.0f}; "
                f"not connected in {sum(1 for r in pub if r.get('connected') == 'false')} periods"
            )
        out.append("")
    out.append("## Milestones, warnings and errors\n")
    out.append("```")
    out.extend(notes[:300])
    if len(notes) > 300:
        out.append(f"… {len(notes) - 300} more")
    out.append("```")
    open(os.path.join(results, "stats.md"), "w").write("\n".join(out) + "\n")
    print("\n".join(out[:60]))


if __name__ == "__main__":
    main(sys.argv[1])
