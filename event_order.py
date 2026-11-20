#!/usr/bin/env python3
# Event ordering (Milestone 4): merges every logs/<process>.log into ONE timeline sorted by
# Lamport time, and checks the clock condition on every logged message.
#
#   python event_order.py                       every event from every process, in Lamport order
#   python event_order.py --grep "GRANT|LEADER" only lines whose text matches the regex
#   python event_order.py --id 9b3a1c04         follow one request (req_id) across services
#   python event_order.py --tail 40             last 40 events
#   python event_order.py --check               verify send L < receive L for every message pair
#   python event_order.py --logs saved_run/     read another folder of logs instead of logs/
#
# Total order: sort by (Lamport time, process name). Two events with the same L in different
# processes are concurrent, so the process name is just an agreed tie-breaker.

import argparse
import glob
import json
import os
import re
import sys
from collections import defaultdict

from common import LOG_DIR

LINE = re.compile(r"^(\d{2}:\d{2}:\d{2}\.\d{3}) L=(\d+)\s+(\S+)\s+(.*)$")
MSG = re.compile(r"^(SEND ->|RECV <-|FAIL xx)\s+peer=(\S+)\s+id=(\S+)\s(.*)$")


def load_events(log_dir=LOG_DIR):
    """Every log line from every process as a dict, in file order."""
    events = []
    for path in sorted(glob.glob(os.path.join(log_dir, "*.log"))):
        with open(path, errors="replace") as f:
            for n, raw in enumerate(f):
                m = LINE.match(raw.rstrip("\n"))
                if not m:
                    continue
                wall, lam, proc, text = m.groups()
                events.append({"wall": wall, "L": int(lam), "proc": proc, "text": text,
                               "file": os.path.basename(path), "n": n})
    return events


def total_order(events):
    return sorted(events, key=lambda e: (e["L"], e["proc"], e["file"], e["n"]))


def fmt(e, width=0):
    s = f"L={e['L']:<5} {e['wall']} {e['proc']:<12} {e['text']}"
    if width and len(s) > width:
        s = s[:width - 3] + "..."
    return s


# ---------- happens-before check ----------
# A message is logged twice: "SEND ->" in the sender's log and "RECV <-" in the receiver's log.
# Lamport's clock condition says the receive must have a larger timestamp than the send.
def message_key(e):
    m = MSG.match(e["text"])
    if not m:
        return None
    direction, peer, req_id, body = m.groups()
    try:
        fields = json.loads(body)
    except ValueError:
        return None
    if "type" in fields:      # a request (or a broker NOTIFY push)
        kind = "req:" + str(fields["type"])
    elif "status" in fields:  # a reply
        kind = "reply"
    else:
        return None
    if direction == "RECV <-":  # logged by the receiver; peer is the sender
        sender, receiver = peer, e["proc"]
    else:                       # SEND -> and FAIL xx are logged by the sender; peer is the receiver
        sender, receiver = e["proc"], peer
    return direction, (req_id, sender, receiver, kind)


def check(events):
    sends, recvs = defaultdict(list), defaultdict(list)
    for e in total_order(events):
        k = message_key(e)
        if not k:
            continue
        direction, key = k
        if direction == "SEND ->":
            sends[key].append(e)
        elif direction == "RECV <-":
            recvs[key].append(e)
        else:  # FAIL xx: that send never got through, drop it so it isn't paired by mistake
            if sends[key]:
                sends[key].pop()

    pairs, bad, unmatched = 0, [], 0
    for key, rs in recvs.items():
        ss = sends.get(key, [])
        for s, r in zip(ss, rs):
            pairs += 1
            if not r["L"] > s["L"]:
                bad.append((s, r))
        unmatched += abs(len(rs) - len(ss))
    for key, ss in sends.items():
        if key not in recvs:
            unmatched += len(ss)
    return pairs, bad, unmatched


def main():
    ap = argparse.ArgumentParser(description="Merge all logs into Lamport order")
    ap.add_argument("--grep", help="only events whose text matches this regex")
    ap.add_argument("--id", help="only events for this req_id")
    ap.add_argument("--proc", help="only events from processes matching this regex")
    ap.add_argument("--tail", type=int, help="only the last N events")
    ap.add_argument("--width", type=int, default=0, help="truncate lines to N characters")
    ap.add_argument("--check", action="store_true", help="verify send L < receive L for every message")
    ap.add_argument("--logs", default=LOG_DIR, help="log folder to read (default: logs/)")
    args = ap.parse_args()

    events = load_events(args.logs)
    if not events:
        print(f"no log lines found in {args.logs}")
        return 1

    if args.check:
        pairs, bad, unmatched = check(events)
        procs = sorted({e["proc"] for e in events})
        print(f"processes: {len(procs)}  events: {len(events)}  messages paired: {pairs}")
        for s, r in bad[:10]:
            print("  VIOLATION:\n    " + fmt(s, 160) + "\n    " + fmt(r, 160))
        status = "PASS" if not bad else "FAIL"
        print(f"{status}: {pairs - len(bad)}/{pairs} messages have receive L > send L "
              f"({unmatched} unpaired line(s) skipped: a peer crashed mid-message, or P2P peer aliases)")
        return 0 if not bad else 1

    out = total_order(events)
    if args.id:
        out = [e for e in out if f"id={args.id}" in e["text"]]
    if args.proc:
        rx = re.compile(args.proc)
        out = [e for e in out if rx.search(e["proc"])]
    if args.grep:
        rx = re.compile(args.grep)
        out = [e for e in out if rx.search(e["text"])]
    if args.tail:
        out = out[-args.tail:]
    for e in out:
        print(fmt(e, args.width))
    return 0


if __name__ == "__main__":
    sys.exit(main())
