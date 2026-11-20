#!/usr/bin/env python3
# Checks whether mutual exclusion held on the shared Trending ledger (Milestone 4).
#   python verify_mutex.py           check the audit trail and the ledger after a run
#   python verify_mutex.py --reset   empty the ledger and audit trail before a new run
#
# Checks:
#   1. No overlap:      replaying the audit trail, no worker ENTERs while another is inside
#   2. No lost updates: ledger total == number of COMMITs the workers made
#   3. Event order:     the ledger's write history has strictly increasing Lamport timestamps
#   4. Fencing:         the fencing tokens on locked writes never go backwards

import argparse
import sys

import ledger


def verify(quiet=False):
    records = ledger.read_audit()
    snap = ledger.read()
    workers = sorted({r["worker"] for r in records})
    commits = [r for r in records if r["event"] == "COMMIT"]
    aborts = [r for r in records if r["event"] == "ABORT"]
    overlaps = [(r, others) for r, others in ledger.replay(records) if others]

    hist = snap["history"]
    lam = [h["L"] for h in hist]
    lam_ok = all(b > a for a, b in zip(lam, lam[1:]))
    toks = [h["token"] for h in hist if h.get("token")]
    tok_ok = all(b > a for a, b in zip(toks, toks[1:]))
    lost = len(commits) - snap["total_plays"]

    ok = not overlaps and lost == 0 and lam_ok and tok_ok
    if not quiet:
        print(f"  workers:                       {', '.join(workers) or '(none)'}")
        print(f"  updates committed (audit):     {len(commits)}   aborted: {len(aborts)}")
        print(f"  ledger total_plays:            {snap['total_plays']}   -> lost updates: {lost}")
        print(f"  overlapping critical sections: {len(overlaps)}")
        for r, others in overlaps[:5]:
            print(f"     {r['worker']} entered while {', '.join(others)} inside")
        if len(overlaps) > 5:
            print(f"     ... and {len(overlaps) - 5} more")
        print(f"  write history Lamport order:   "
              f"{'strictly increasing' if lam_ok else 'OUT OF ORDER'} over {len(lam)} write(s)"
              + (f" (L={lam[0]} ... L={lam[-1]})" if lam else ""))
        if toks:
            print(f"  fencing tokens:                "
                  f"{'always increasing' if tok_ok else 'WENT BACKWARDS'} ({toks[0]} ... {toks[-1]})")
        print(f"  per title:                     {dict(sorted(snap['plays'].items()))}")
        print(f"  RESULT: {'PASS: mutual exclusion held, no update was lost' if ok else 'FAIL: conflicting updates happened'}")
    return ok


def main():
    ap = argparse.ArgumentParser(description="verify mutual exclusion on the shared ledger")
    ap.add_argument("--reset", action="store_true", help="empty the ledger and the audit trail")
    args = ap.parse_args()
    if args.reset:
        ledger.reset()
        print(f"  reset {ledger.LEDGER_PATH} and {ledger.AUDIT_PATH}")
        return 0
    return 0 if verify() else 1


if __name__ == "__main__":
    sys.exit(main())
