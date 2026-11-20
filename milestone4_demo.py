#!/usr/bin/env python3
"""
CECS 327 - Milestone 4: Coordination
(logical clocks, leader election, distributed mutual exclusion, event ordering)

Starts its own StreamSim cluster, quietly (every service still writes logs/<name>.log),
then walks through each video requirement with readable on-screen output:

  Part 1  Logical (Lamport) timestamps carried in real messages
  Part 2  Leader election (Bully) and leadership terms
  Part 3  The shared resource WITHOUT mutual exclusion: the race, lost updates
  Part 4  Mutual exclusion through the elected leader, then the leader/coordinator crashes
  Part 5  Evidence that conflicting operations were prevented
  Part 6  Leader replacement: the old leader restarts and takes over again

    python milestone4_demo.py            runs straight through (about 1 minute)
    python milestone4_demo.py --pause    waits for ENTER before each part (for recording)

Stop any other StreamSim cluster first (run_all.py --keep uses the same ports).
"""

import argparse
import glob
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time

os.environ["STREAMSIM_QUIET"] = "1"  # this script's own logger writes to its log file only

from common import (CLOCK, DATA_DIR, LOG_DIR, get_logger, log_msg, marshal,  # noqa: E402
                    send_request, unmarshal)
from config import CHUNK_NODES, GATEWAY, LOCK_LEASE, METADATA_REPLICAS  # noqa: E402

PY = sys.executable
ENV = dict(os.environ)  # children inherit STREAMSIM_QUIET=1
NAME = "m4-demo"
W = 104                 # line width for the terminal
EDGES = ["edge1", "edge2", "edge3"]
procs = {}
log = None
ARGS = None

COLOR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def paint(text, code):
    return f"\033[{code}m{text}\033[0m" if COLOR else text


def yellow(t): return paint(t, "33;1")
def red(t): return paint(t, "31;1")
def green(t): return paint(t, "32;1")
def cyan(t): return paint(t, "36")


def highlight_lamport(s):
    return re.sub(r'"lamport": \d+', lambda m: yellow(m.group(0)), s)


def clip(s, width=W):
    return s if len(s) <= width else s[:width - 3] + "..."


# ---------------- process control ----------------
def start(name, *argv):
    procs[name] = subprocess.Popen([PY, *argv], env=ENV, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL)


def kill(name):
    procs[name].terminate()
    procs[name].wait()


def port_open(addr):
    try:
        socket.create_connection(addr, timeout=0.5).close()
        return True
    except OSError:
        return False


def health(name):
    r = send_request(log, NAME, name, METADATA_REPLICAS[name], "HEALTH", timeout=1.0, quiet=True)
    return r["data"] if r and r["status"] == "ok" else None


def agreed_leader(expect_all=False):
    views = {n: health(n) for n in METADATA_REPLICAS}
    views = {n: v["leader"] for n, v in views.items() if v}
    if expect_all and len(views) < len(METADATA_REPLICAS):
        return None
    leaders = set(views.values())
    if views and len(leaders) == 1 and None not in leaders:
        return leaders.pop()
    return None


def wait_for(cond, timeout):
    end = time.time() + timeout
    while time.time() < end:
        v = cond()
        if v:
            return v
        time.sleep(0.3)
    return None


def workers(names, *extra):
    # worker stdout is shown: each prints one short line per update
    return [subprocess.Popen([PY, "worker.py", "--name", n, *extra], env=ENV) for n in names]


# ---------------- display ----------------
def part(n, title, *lines):
    print("\n" + "#" * W)
    print(f"  PART {n}: {title.upper()}")
    print("#" * W)
    for line in lines:
        print("  " + line)
    if ARGS.pause:
        input(cyan("\n  --- press ENTER to run this part ---"))
    else:
        time.sleep(1.5)
    print()


def show(events, indent="   "):
    from event_order import fmt
    for e in events:
        print(indent + clip(fmt(e), W - len(indent)))


def run_quiet_tool(*argv):
    out = subprocess.run([PY, *argv], env=ENV, capture_output=True, text=True).stdout
    for line in out.rstrip().splitlines():
        if "PASS" in line:
            line = green(line)
        elif "FAIL" in line or "lost updates: " in line and not line.rstrip().endswith(": 0"):
            line = red(line)
        print(line)


class CoordinatorTail(threading.Thread):
    """Prints new coordinator events from logs/meta*.log as they are written."""
    PATTERN = re.compile(r"^(GRANT|LEASE|MUTEX|LEADER|NODE)\b")

    def __init__(self):
        super().__init__(daemon=True)
        self.pos = {p: os.path.getsize(p) for p in glob.glob(os.path.join(LOG_DIR, "meta*.log"))}
        self.done = threading.Event()
        self.lock = threading.Lock()

    def run(self):
        while not self.done.is_set():
            self.poll()
            time.sleep(0.1)
        self.poll()

    def stop(self):
        time.sleep(0.4)
        self.done.set()
        self.join()

    def poll(self):
        from event_order import LINE
        with self.lock:
            batch = []
            for path in sorted(glob.glob(os.path.join(LOG_DIR, "meta*.log"))):
                pos = self.pos.get(path, 0)
                with open(path, "rb") as f:
                    f.seek(pos)
                    data = f.read()
                end = data.rfind(b"\n")
                if end < 0:
                    continue
                self.pos[path] = pos + end + 1
                for raw in data[:end + 1].decode(errors="replace").splitlines():
                    m = LINE.match(raw)
                    if m and self.PATTERN.match(m.group(4)):
                        batch.append((int(m.group(2)), m.group(3), m.group(4)))
            for lam, proc, text in sorted(batch):  # each batch in Lamport order
                text = text.replace("trending -> ", "").replace(
                    f" lease={LOCK_LEASE:.0f}s; still waiting=", "  waiting=")
                line = clip(f"  > {proc} L={lam:<5} {text}")
                if text.startswith(("NODE", "LEADER", "MUTEX", "LEASE")):
                    line = yellow(line)
                print(line, flush=True)


# ---------------- the demo ----------------
def main():
    global log, ARGS
    ap = argparse.ArgumentParser(description="Milestone 4 guided demo")
    ap.add_argument("--pause", action="store_true", help="wait for ENTER before each part")
    ARGS = ap.parse_args()

    if port_open(GATEWAY) or any(port_open(a) for a in METADATA_REPLICAS.values()):
        print("Another StreamSim cluster is running (ports in use). Stop it first (Ctrl+C in that terminal).")
        return 1

    shutil.rmtree(LOG_DIR, ignore_errors=True)
    shutil.rmtree(DATA_DIR, ignore_errors=True)
    log = get_logger(NAME)
    import ledger
    from event_order import check, load_events, total_order

    print("=" * W)
    print("   STREAMSIM  MILESTONE 4: LOGICAL CLOCKS, LEADER ELECTION, MUTUAL EXCLUSION")
    print("=" * W)
    print("  Starting the cluster: meta1-3, chunk1-3, broker, tracker, gateway (logs in logs/) ...")
    for n in METADATA_REPLICAS:
        start(n, "metadata.py", "--name", n)
    for n in CHUNK_NODES:
        start(n, "chunk_node.py", "--name", n)
    start("broker", "broker.py")
    start("tracker", "tracker.py")
    time.sleep(0.5)
    start("gateway", "gateway.py")
    leader = wait_for(lambda: agreed_leader(expect_all=True), 15)
    subprocess.run([PY, "ingest.py"], env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"  Cluster up. Leader: {leader}. Sample titles uploaded.")

    # ---------------- Part 1 ----------------
    part(1, "Logical clocks: every message carries a Lamport timestamp",
         "Every process keeps its own Lamport clock C (common.py, class LamportClock):",
         "   send a message:     C = C + 1, and the message carries \"lamport\": C",
         "   receive a message:  C = max(C, the message's lamport) + 1",
         "   local event:        C = C + 1   (election won, lock granted, critical section entered)",
         "Here is one real SEARCH request and its reply, exactly as sent over the TCP socket:")
    req_id = "m4demo01"
    ts = CLOCK.tick()
    msg = {"type": "SEARCH", "req_id": req_id, "sender": NAME, "lamport": ts,
           "payload": {"query": "sci-fi"}}
    raw = marshal(msg)
    log_msg(log, "SEND ->", "gateway", req_id, ts=ts, type="SEARCH", payload=msg["payload"])
    with socket.create_connection(GATEWAY, timeout=3) as s:
        s.sendall(raw)
        reply_raw = s.makefile("rb").readline()
    reply = unmarshal(reply_raw)
    rts = CLOCK.update(reply.get("lamport"))
    log_msg(log, "RECV <-", "gateway", req_id, ts=rts, status=reply["status"], data=reply.get("data"))
    print("   request on the wire: " + highlight_lamport(clip(raw.decode().rstrip(), W - 24)))
    print("   reply on the wire:   " + highlight_lamport(clip(reply_raw.decode().rstrip(), W - 24)))
    print(f"\n   My clock was {ts} when I sent; the gateway's reply carried {reply['lamport']}, "
          f"so my clock jumped to max({ts}, {reply['lamport']}) + 1 = {rts}.")
    time.sleep(0.4)
    trace = [e for e in total_order(load_events()) if f"id={req_id}" in e["text"]]
    print("\n   The same request in every process's log, merged by Lamport time "
          "(python event_order.py --id m4demo01):")
    show(trace)
    pairs, bad, _ = check(trace)
    print("   " + green(f"{pairs - len(bad)}/{pairs} hops: the receive timestamp is larger than the send timestamp"))

    # ---------------- Part 2 ----------------
    part(2, "Leader election (Bully algorithm)",
         "Priority meta1 < meta2 < meta3. On startup (or when the leader stops answering) a replica sends",
         "ELECTION to every higher replica. If none answers it wins, picks term = highest term seen + 1,",
         "and multicasts COORDINATOR. The leader is also the LOCK COORDINATOR for mutual exclusion.",
         "Election events from the logs, in Lamport order:")
    evs = [e for e in total_order(load_events())
           if re.match(r"^(ELECT |LEADER|MUTEX)", e["text"])]
    show(evs[:12])
    print()
    for n in METADATA_REPLICAS:
        h = health(n)
        print(f"   {n}: leader={h['leader']}  term={h['term']}" if h else f"   {n}: down")

    # ---------------- Part 3 ----------------
    part(3, "Shared resource WITHOUT mutual exclusion (the race)",
         "Shared resource: data/shared/trending.json, the Trending Now play counts shown to viewers.",
         "3 edge workers each record 5 plays: read the file, add 1, write it back (0.4 s in between).",
         "No coordination here, so updates overlap and overwrite each other.")
    ledger.reset()
    for p in workers(EDGES, "--updates", "5", "--no-lock"):
        p.wait()
    print("\n   python verify_mutex.py")
    run_quiet_tool("verify_mutex.py")

    # ---------------- Part 4 ----------------
    coord = agreed_leader() or leader
    part(4, f"Mutual exclusion through the elected leader ({coord}), then it crashes",
         "Centralized algorithm. Each update: WANT (tick clock = request timestamp) -> LOCK_REQUEST to",
         f"the leader -> GRANT -> read/add/write -> LOCK_RELEASE. Waiting requests are queued by Lamport",
         "request timestamp (ties: node name). Each grant has a fencing token [term, n] and a 4 s lease.",
         f"Lines starting with '>' are the coordinators' log events, live. We kill {coord} partway through.")
    ledger.reset()
    tail = CoordinatorTail()
    tail.start()
    ws = workers(EDGES, "--updates", "6")
    wait_for(lambda: ledger.read()["version"] >= 5, 30)
    tail.poll()  # print everything the coordinator logged up to this moment
    print(red(f"\n  >>> KILLING the leader / lock coordinator {coord} (process terminated) <<<\n"), flush=True)
    kill(coord)
    for p in ws:
        p.wait()
    tail.stop()
    new = agreed_leader()

    # arrival order vs grant order at the new coordinator
    mine = [e for e in total_order(load_events()) if e["proc"] == new]
    started = next((i for i, e in enumerate(mine) if e["text"].startswith("MUTEX") and "now lock" in e["text"]), None)
    if started is not None:
        arrived, granted = [], []
        for e in mine[started:]:
            q = re.match(r"^QUEUE\s+(\S+) wants \S+ \(request L=(\d+)\)", e["text"])
            g = re.match(r"^GRANT\s+\S+ -> (\S+) \(request L=(\d+)\)", e["text"])
            if q and not granted:
                arrived.append(f"{q.group(1)}@L{q.group(2)}")
            if g:
                granted.append(f"{g.group(1)}@L{g.group(2)}")
                if len(granted) == len(arrived):
                    break
        if arrived:
            print(f"\n   At {new}, waiting requests ARRIVED in this order:  {', '.join(arrived)}")
            print(f"   and were GRANTED in Lamport order:                 " + green(", ".join(granted)))

    # ---------------- Part 5 ----------------
    part(5, "Evidence that conflicting operations were prevented",
         "verify_mutex.py replays the append-only audit trail (who was inside the critical section when)",
         "and checks the ledger. event_order.py --check pairs every logged SEND with its RECV.")
    print("   python verify_mutex.py")
    run_quiet_tool("verify_mutex.py")
    print("\n   python event_order.py --check")
    run_quiet_tool("event_order.py", "--check")
    print("\n   python client.py trending   (viewers read the ledger; no lock needed to read)")
    subprocess.run([PY, "client.py", "trending"], env=ENV)

    # ---------------- Part 6 ----------------
    part(6, f"Leader replacement: {coord} comes back",
         f"{coord} outranks {new}, so on restart it bullies its way back: new term, new coordinator.",
         "A NEW coordinator waits one lease (4 s) before its first grant, so any lock the previous",
         "coordinator handed out has expired. Then two workers record 2 more plays each.")
    tail = CoordinatorTail()
    tail.start()
    start(coord, "metadata.py", "--name", coord)
    wait_for(lambda: agreed_leader(expect_all=True) == coord, 20)
    for p in workers(EDGES[:2], "--updates", "2"):
        p.wait()
    tail.stop()
    print()
    run_quiet_tool("verify_mutex.py")

    print("\n" + "=" * W)
    print("   DONE. Every process's log: logs/<name>.log   Merged timeline: python event_order.py")
    print("=" * W)
    return 0


if __name__ == "__main__":
    try:
        code = main()
    except KeyboardInterrupt:
        code = 130
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.terminate()
        for p in procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
    sys.exit(code)
