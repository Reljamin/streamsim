# The shared resource for Milestone 4: the "Trending Now" ledger.
#
#   data/shared/trending.json   play counts per title + total, read and rewritten by every edge worker
#   data/shared/trending.audit  append-only audit trail (ENTER / COMMIT / ABORT / EXIT per update)
#
# The ledger is ONE file that many processes update with read-modify-write:
#   read the counts -> add this worker's plays -> write the whole file back.
# The file has no locking of its own (think of a plain file on a shared network drive, or an
# object in a bucket). If two workers overlap, the second write silently overwrites the first
# one's update (a "lost update"). That is why updates must go through the distributed lock.
#
# Writes use temp file + rename, so a READER always sees a complete file. Readers (the gateway's
# TRENDING request) therefore don't need the lock; only writers do.

import json
import os
import time

from common import DATA_DIR
from config import LOCK_LEASE, LOCK_SAFETY_MARGIN, SHARED_RESOURCE

SHARED_DIR = os.path.join(DATA_DIR, "shared")
LEDGER_PATH = os.path.join(SHARED_DIR, f"{SHARED_RESOURCE}.json")
AUDIT_PATH = os.path.join(SHARED_DIR, f"{SHARED_RESOURCE}.audit")
HISTORY_KEEP = 200  # newest update records kept inside the ledger


def empty():
    # version: bumped on every write.  fence: fencing token of the last locked writer.
    # last_lamport: Lamport time of the last write (reading the ledger counts as a receive).
    return {"version": 0, "total_plays": 0, "plays": {}, "fence": [0, 0],
            "last_lamport": 0, "history": []}


def read():
    try:
        with open(LEDGER_PATH) as f:
            return json.load(f)
    except FileNotFoundError:
        return empty()


def write(ledger, writer):
    os.makedirs(SHARED_DIR, exist_ok=True)
    ledger["history"] = ledger["history"][-HISTORY_KEEP:]
    tmp = f"{LEDGER_PATH}.{writer}.tmp"  # one temp file per writer so writers never share one
    with open(tmp, "w") as f:
        json.dump(ledger, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    for _ in range(20):  # Windows can refuse a rename while another process is reading the file
        try:
            os.replace(tmp, LEDGER_PATH)
            return
        except PermissionError:
            time.sleep(0.05)
    os.replace(tmp, LEDGER_PATH)


def reset():
    os.makedirs(SHARED_DIR, exist_ok=True)
    for p in (LEDGER_PATH, AUDIT_PATH):
        if os.path.exists(p):
            os.remove(p)
    write(empty(), "reset")


# ---------- audit trail (used to PROVE whether updates ever overlapped) ----------
# Each line is appended with O_APPEND, so the OS writes them in one real-time order.

def audit(event, worker, **fields):
    os.makedirs(SHARED_DIR, exist_ok=True)
    rec = dict(event=event, worker=worker, t=round(time.time(), 4), **fields)
    fd = os.open(AUDIT_PATH, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, (json.dumps(rec) + "\n").encode())
    finally:
        os.close(fd)


def read_audit():
    try:
        with open(AUDIT_PATH) as f:
            return [json.loads(line) for line in f if line.strip()]
    except FileNotFoundError:
        return []


def replay(records):
    """Walk the audit trail in order. Yields (record, others_inside) for every ENTER.
    A live holder never stays inside longer than LOCK_LEASE - LOCK_SAFETY_MARGIN (it checks
    its lease before writing), so a worker that ENTERed and never EXITed after that long
    has crashed; it no longer counts as inside. The coordinator reclaims its lock later still."""
    inside = {}  # worker -> time it entered
    for r in records:
        for w, t in list(inside.items()):
            if r["t"] - t > LOCK_LEASE - LOCK_SAFETY_MARGIN:
                del inside[w]
        if r["event"] == "ENTER":
            yield r, sorted(w for w in inside if w != r["worker"])
            inside[r["worker"]] = r["t"]
        elif r["event"] == "EXIT":
            inside.pop(r["worker"], None)


def others_inside(worker):
    """Who else is inside the critical section right now (live check used by workers)."""
    last = None
    for r, others in replay(read_audit()):
        if r["worker"] == worker:
            last = others
    return last or []
