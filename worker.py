# Edge worker (Milestone 4): an edge server that records the plays it handled into the shared
# "Trending Now" ledger (see ledger.py). Several workers update the same ledger, so every
# update is a CRITICAL SECTION: read the counts, add one play, write the file back.
#
#   python worker.py --name edge1                      safe: get the distributed lock first
#   python worker.py --name edge1 --no-lock            unsafe: plain read-modify-write (shows the race)
#   python worker.py --name edge3 --crash-in-cs 2      crash while holding the lock (lease test)
#
# Mutual exclusion (centralized algorithm): the elected metadata leader is the coordinator.
#   1. WANT:    tick the Lamport clock; that timestamp is this request's place in the queue
#   2. REQUEST: LOCK_REQUEST{req_ts} to the leader; the reply comes back when we're granted
#   3. ENTER the critical section, read + update + write the ledger
#   4. RELEASE: LOCK_RELEASE{token} to the leader, which grants the next request in Lamport order
# If the coordinator crashes while we wait, we ask the newly elected leader with the SAME
# request timestamp, so we keep our place in line.

import argparse
import os
import random
import sys
import time

import ledger
from common import CLOCK, call_metadata, get_logger, log_event
from config import LOCK_SAFETY_MARGIN, LOCK_WAIT, SHARED_RESOURCE, WRITE_RETRY_SECONDS

TITLES = ["v001", "v002", "v003", "v004"]


def main():
    ap = argparse.ArgumentParser(description="StreamSim edge worker (shared Trending ledger)")
    ap.add_argument("--name", required=True, help="worker name, e.g. edge1")
    ap.add_argument("--updates", type=int, default=5, help="how many plays to record")
    ap.add_argument("--work", type=float, default=0.4,
                    help="seconds spent between reading and writing the ledger (recomputing the ranking)")
    ap.add_argument("--pause", type=float, default=0.1, help="seconds between updates")
    ap.add_argument("--no-lock", action="store_true", help="skip mutual exclusion (shows the race)")
    ap.add_argument("--crash-in-cs", type=int, default=0, metavar="K",
                    help="crash inside the critical section on update K, without releasing")
    args = ap.parse_args()

    name = args.name
    locked = not args.no_lock
    log = get_logger(name)
    offset = sum(map(ord, name))  # each worker starts on a different title
    stats = {"committed": 0, "aborted": 0, "conflicts": 0}

    def say(text):
        print(f"  [{name}] {text}", flush=True)

    def acquire(req_ts):
        payload = {"resource": SHARED_RESOURCE, "node": name, "req_ts": req_ts}
        warned = False
        give_up = time.time() + 120
        while time.time() < give_up:
            # write=True: goes to the leader and follows "not leader" hints, like a catalog write.
            # retry_for=0: one pass over the replicas, so WE notice and report a dead coordinator.
            r = call_metadata(log, name, "LOCK_REQUEST", payload, write=True,
                              timeout=LOCK_WAIT + 3, retry_for=0)
            if r and r["status"] == "ok" and r["data"].get("granted"):
                return r["data"]
            if r is None:
                if not warned:
                    log_event(log, "RETRY", f"no lock coordinator reachable; keeping request L={req_ts}")
                    say(f"lock coordinator unreachable (crashed?); will ask the new leader "
                        f"with the SAME request L={req_ts}")
                    warned = True
                time.sleep(0.5)
        raise RuntimeError("gave up waiting for the lock")

    def release(token):
        r = call_metadata(log, name, "LOCK_RELEASE",
                          {"resource": SHARED_RESOURCE, "node": name, "token": token},
                          write=True, retry_for=0)
        return bool(r and r["status"] == "ok" and r["data"].get("released"))

    log_event(log, "START", f"{args.updates} update(s) to {SHARED_RESOURCE}, "
                            f"{'WITH' if locked else 'WITHOUT'} the distributed lock")
    for i in range(args.updates):
        title = TITLES[(offset + i) % len(TITLES)]
        token, grant, lease_end = None, None, None

        if locked:
            # this event's Lamport time is the request timestamp the coordinator queues by
            req_ts = log_event(log, "WANT", f"lock on {SHARED_RESOURCE} (this L = my request timestamp)")
            grant = acquire(req_ts)
            token = grant["token"]
            lease_end = time.monotonic() + grant["lease"] - LOCK_SAFETY_MARGIN

        # ---------------- critical section ----------------
        ets = log_event(log, "ENTER", f"critical section on {SHARED_RESOURCE} token={token}")
        ledger.audit("ENTER", name, L=ets, token=token)
        others = ledger.others_inside(name)
        if others:
            stats["conflicts"] += 1
            log_event(log, "CONFLICT", f"{others} inside the critical section at the same time as me")
            say(f"!! CONFLICT: {', '.join(others)} also inside the critical section")

        snap = ledger.read()
        CLOCK.update(snap.get("last_lamport", 0))  # reading the ledger = receiving its last writer's time
        before = snap["total_plays"]

        if args.crash_in_cs == i + 1:
            log_event(log, "CRASH", f"simulated crash inside the critical section, holding token={token}")
            say(f"simulating a CRASH inside the critical section (token={token} never released)")
            os._exit(1)

        time.sleep(args.work)  # recomputing the ranking: unprotected updates collide in this gap

        reason = None
        if locked:  # fencing: never write with a lock we might no longer hold
            fresh = ledger.read()
            if time.monotonic() > lease_end:
                reason = "lease nearly expired"
            elif fresh["fence"] > token:
                reason = f"stale token {token}: ledger already written with {fresh['fence']}"
            elif fresh["version"] != snap["version"]:
                reason = "ledger changed while I held the lock"

        if reason:
            stats["aborted"] += 1
            log_event(log, "ABORT", reason)
            ledger.audit("ABORT", name, reason=reason)
            ledger.audit("EXIT", name, L=log_event(log, "EXIT", "critical section (aborted)"))
            say(f"ABORTED update: {reason}")
        else:
            new = snap
            new["plays"][title] = new["plays"].get(title, 0) + 1
            new["total_plays"] = before + 1
            new["version"] = snap["version"] + 1
            if locked:
                new["fence"] = token
            wts = log_event(log, "WRITE", f"{title} total {before}->{before + 1} "
                                          f"version={new['version']} token={token}")
            new["last_lamport"] = wts
            new["history"].append({"worker": name, "title": title, "L": wts, "token": token,
                                   "total": before + 1, "version": new["version"]})
            ledger.write(new, name)
            ledger.audit("COMMIT", name, L=wts, title=title, total=before + 1, token=token)
            ledger.audit("EXIT", name, L=log_event(log, "EXIT", "critical section"))
            stats["committed"] += 1
            if locked:
                say(f"L={wts:<4} WRITE {title} total {before}->{before + 1}  token={token} "
                    f"from {grant['coordinator']} (asked at L={req_ts})")
            else:
                say(f"L={wts:<4} WRITE {title} total {before}->{before + 1}  (no lock)")
        # ---------------- end of critical section ----------------

        if locked:
            release(token)
        time.sleep(args.pause + random.uniform(0, args.pause))  # a little jitter, like real traffic

    log_event(log, "DONE", f"committed={stats['committed']} aborted={stats['aborted']} "
                           f"conflicts={stats['conflicts']}")
    say(f"done: {stats['committed']} committed, {stats['aborted']} aborted, "
        f"{stats['conflicts']} conflict(s) seen")
    return 0


if __name__ == "__main__":
    sys.exit(main())
