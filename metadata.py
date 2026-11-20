# Metadata replica: stores the catalog (titles, genres) and each video's chunk list.
# The chunk list ("manifest") says which nodes hold each chunk.
# Run three of them:  python metadata.py --name meta1   (and meta2, meta3)
#
# Reads  (LIST, SEARCH, GET_MANIFEST) are served by ANY replica.
# Writes (ADD_TITLE, SET_CHUNKS) are only accepted by the elected LEADER. The leader gives
# each write the next sequence number, applies it, then multicasts it to the other replicas,
# so every replica applies the same writes in the same order.
#
# Leader election is the Bully algorithm (highest-priority live replica wins):
#   ELECTION     sent to every higher replica. An "ok" reply means "I'm alive, I'll take over".
#   COORDINATOR  multicast to the whole group by the winner: "I'm the leader now".
# Followers ping the leader every LEADER_CHECK_INTERVAL and start an election if it's gone.
# Every win starts a new TERM (1, 2, 3, ...). The winner picks max(term seen in the group) + 1,
# so terms only go up, even across crashes (the term is saved in catalog.json).
#
# Milestone 4: the leader is ALSO the lock coordinator for distributed mutual exclusion
# (centralized algorithm). Workers send LOCK_REQUEST / LOCK_RELEASE to the leader.
#   - Waiting requests are queued by their Lamport request timestamp (ties: node name),
#     so the lock is granted in logical-time order, not network-arrival order.
#   - A grant carries a fencing token [term, n] and a lease (LOCK_LEASE seconds).
#   - A NEW coordinator waits one lease before its first grant, so a lock granted by the
#     coordinator that just crashed has expired before anyone else can get it.
#
# Handles: HEALTH, LIST, SEARCH, GET_MANIFEST, ADD_TITLE, SET_CHUNKS,
#          ELECTION, COORDINATOR, REPLICATE, STATE, SYNC,
#          LOCK_REQUEST, LOCK_RELEASE, LOCK_STATUS

import argparse
import copy
import json
import os
import threading
import time

from common import DATA_DIR, get_logger, log_event, make_server, multicast, send_request
from config import ELECTION_TIMEOUT, LEADER_CHECK_INTERVAL, LOCK_LEASE, LOCK_WAIT, METADATA_REPLICAS

NAMES = list(METADATA_REPLICAS)  # list order = Bully priority (last = highest)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True, choices=NAMES)
    me = ap.parse_args().name
    log = get_logger(me)

    prio = NAMES.index(me)
    others = {n: a for n, a in METADATA_REPLICAS.items() if n != me}
    higher = {n: a for n, a in others.items() if NAMES.index(n) > prio}

    # Each replica keeps its own copy on its own disk, e.g. data/meta1/catalog.json
    store_dir = os.path.join(DATA_DIR, me)
    os.makedirs(store_dir, exist_ok=True)
    catalog_path = os.path.join(store_dir, "catalog.json")

    lock = threading.Lock()           # many handler threads read/write the catalog, so guard it
    write_lock = threading.Lock()     # leader: one write at a time, so followers get them in order
    election_lock = threading.Lock()  # only one election at a time on this replica
    coordinator_seen = threading.Event()

    # seq = number of writes applied so far. Replicas with the same seq have the same catalog.
    # term = leadership term this replica knows about (bumped by every election win).
    state = {"seq": 0, "titles": {}, "leader": None, "electing": False, "term": 0}

    # Load saved catalog from disk if it exists (crash-recovery)
    if os.path.exists(catalog_path):
        with open(catalog_path) as f:
            saved = json.load(f)
        state["seq"], state["titles"] = saved["seq"], saved["titles"]
        state["term"] = saved.get("term", 0)

    # Write to a temp file then rename, so a crash mid-write can't corrupt the catalog.
    # Caller must hold `lock`.
    def save():
        tmp = catalog_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"seq": state["seq"], "term": state["term"], "titles": state["titles"]}, f, indent=2)
        os.replace(tmp, catalog_path)

    # Short version of a title (no chunk list) for browse/search results
    def summary(v):
        return {k: v[k] for k in ("video_id", "title", "genre", "year")}

    # Copy the whole catalog from another replica (used to catch up after being down)
    def sync_from(name, req_id=None):
        resp = send_request(log, me, name, METADATA_REPLICAS[name], "SYNC", {"from": me}, req_id)
        if not resp or resp["status"] != "ok":
            return False
        with lock:
            state["titles"], state["seq"] = resp["data"]["titles"], resp["data"]["seq"]
            save()
        log_event(log, "SYNCED", f"from {name}: seq={state['seq']} titles={len(state['titles'])}")
        return True

    # ---------- Leader: apply a write, then multicast it to the group ----------
    def leader_write(entry, req_id):
        with write_lock:
            with lock:
                seq = state["seq"] + 1
                state["titles"][entry["video_id"]] = entry
                state["seq"] = seq
                save()
            # Group communication: every other replica gets the same update, tagged with its seq
            results = multicast(log, me, others, "REPLICATE",
                                {"from": me, "seq": seq, "entry": entry}, req_id)
        acks = [n for n, r in results.items() if r and r["status"] == "ok"]
        return seq, acks

    # ---------- Distributed mutual exclusion: the leader is the lock coordinator ----------
    mx = threading.Condition()  # guards `locks` and `coord`; queued requests sleep on it
    locks = {}                  # resource -> {"holder", "token", "lease_until", "queue": {node: req_ts}}
    coord = {"term": None, "issued": 0, "grace_until": 0.0}  # term None = not coordinating

    def lock_entry(resource):
        return locks.setdefault(resource, {"holder": None, "token": None, "lease_until": 0.0,
                                           "queue": {}})

    def queue_order(entry):
        # Lamport order: smallest request timestamp first, node name breaks ties
        return sorted(entry["queue"].items(), key=lambda kv: (kv[1], kv[0]))

    def queue_str(entry):
        return "[" + ", ".join(f"{n}@L{t}" for n, t in queue_order(entry)) + "]"

    def start_coordinating(term):
        with mx:
            continuing = coord["term"] is not None  # I was already the coordinator (re-won)
            coord["term"] = term
            if not continuing:
                locks.clear()
                coord["issued"] = 0
                # A previous coordinator may have granted a lease that is still running.
                # Term 1 means there never was a previous coordinator.
                grace = LOCK_LEASE if term > 1 else 0.0
                coord["grace_until"] = time.monotonic() + grace
            mx.notify_all()
        if continuing:
            log_event(log, "MUTEX", f"still lock coordinator (term {term}); queue and holder kept")
        elif grace:
            log_event(log, "MUTEX", f"now lock coordinator (term {term}); waiting {grace:.0f}s grace "
                                    f"so any lease from the old coordinator expires")
        else:
            log_event(log, "MUTEX", f"now lock coordinator (term {term})")

    def stop_coordinating(new_leader):
        with mx:
            if coord["term"] is None:
                return
            coord["term"] = None
            locks.clear()
            mx.notify_all()  # queued requests wake up and answer "not leader"
        log_event(log, "MUTEX", f"no longer lock coordinator; {new_leader} takes over")

    def lock_request(p):
        res, node, rts = p["resource"], p["node"], int(p["req_ts"])
        deadline = time.monotonic() + LOCK_WAIT
        with mx:
            if coord["term"] is None:
                return "error", {"error": "not leader", "leader": state["leader"]}
            entry = lock_entry(res)
            if entry["holder"] == node and time.monotonic() < entry["lease_until"]:
                # Duplicate request (our earlier GRANT reply was lost): hand back the same grant
                return "ok", {"granted": True, "resource": res, "token": entry["token"],
                              "lease": max(0.0, entry["lease_until"] - time.monotonic()),
                              "coordinator": me}
            entry["queue"][node] = min(rts, entry["queue"].get(node, rts))
            log_event(log, "QUEUE", f"{node} wants {res} (request L={rts}); holder={entry['holder']} "
                                    f"queue={queue_str(entry)}")
            while True:
                if coord["term"] is None or locks.get(res) is not entry:  # stepped down meanwhile
                    return "error", {"error": "not leader", "leader": state["leader"]}
                now = time.monotonic()
                if entry["holder"] and now >= entry["lease_until"]:
                    log_event(log, "LEASE", f"{entry['holder']}'s lease on {res} expired "
                                            f"(token {entry['token']}); taking the lock back")
                    entry["holder"] = entry["token"] = None
                head = queue_order(entry)[0][0]
                if entry["holder"] is None and now >= coord["grace_until"] and head == node:
                    del entry["queue"][node]
                    coord["issued"] += 1
                    token = [coord["term"], coord["issued"]]
                    entry.update(holder=node, token=token, lease_until=now + LOCK_LEASE)
                    gts = log_event(log, "GRANT", f"{res} -> {node} (request L={rts}) token={token} "
                                                  f"lease={LOCK_LEASE:.0f}s; still waiting={queue_str(entry)}")
                    mx.notify_all()
                    return "ok", {"granted": True, "resource": res, "token": token,
                                  "lease": LOCK_LEASE, "grant_ts": gts, "coordinator": me}
                if now >= deadline:  # tell the worker to ask again (it keeps its request timestamp)
                    entry["queue"].pop(node, None)
                    mx.notify_all()
                    return "ok", {"granted": False, "retry": True}
                wake = deadline
                if entry["holder"]:
                    wake = min(wake, entry["lease_until"])
                if now < coord["grace_until"]:
                    wake = min(wake, coord["grace_until"])
                mx.wait(max(0.01, wake - now))

    def lock_release(p):
        res, node, token = p["resource"], p["node"], p.get("token")
        with mx:
            if coord["term"] is None:
                return "error", {"error": "not leader", "leader": state["leader"]}
            entry = locks.get(res)
            if entry and entry["holder"] == node and entry["token"] == token:
                entry["holder"] = entry["token"] = None
                log_event(log, "RELEASE", f"{node} released {res} (token {token}); "
                                          f"waiting={queue_str(entry)}")
                mx.notify_all()
                return "ok", {"released": True}
        log_event(log, "RELEASE", f"ignored release of {res} from {node} (token {token}): not the "
                                  f"current holder here (lease expired or coordinator changed)")
        return "ok", {"released": False, "note": "not the current holder"}

    def lock_status():
        with mx:
            now = time.monotonic()
            return {"coordinator": me if coord["term"] is not None else None,
                    "term": coord["term"], "grace_left": round(max(0.0, coord["grace_until"] - now), 2),
                    "locks": {r: {"holder": e["holder"], "token": e["token"],
                                  "lease_left": round(max(0.0, e["lease_until"] - now), 2),
                                  "queue": queue_order(e)} for r, e in locks.items()}}

    # ---------- Bully election ----------
    def run_election(reason):
        with election_lock:
            if state["electing"]:
                return
            state["electing"] = True
        try:
            while True:
                log_event(log, "ELECT", f"starting election ({reason}); asking higher replicas {list(higher)}")
                coordinator_seen.clear()
                answers = multicast(log, me, higher, "ELECTION", {"from": me}, timeout=1.0) if higher else {}
                if any(r and r["status"] == "ok" for r in answers.values()):
                    # A higher replica is alive and will take over. Wait for its COORDINATOR.
                    if coordinator_seen.wait(ELECTION_TIMEOUT):
                        return
                    reason = "higher replica answered but never announced itself"
                    continue
                # Nobody higher answered: I win
                become_leader()
                return
        finally:
            state["electing"] = False

    def become_leader():
        # Before taking over, catch up to the most up-to-date replica so no writes are lost.
        # The same STATE replies tell us the highest term anyone has seen.
        states = multicast(log, me, others, "STATE", {"from": me}, timeout=1.0)
        best, best_seq, top_term = None, state["seq"], state["term"]
        for n, r in states.items():
            if r and r["status"] == "ok":
                top_term = max(top_term, r["data"].get("term", 0))
                if r["data"]["seq"] > best_seq:
                    best, best_seq = n, r["data"]["seq"]
        if best:
            sync_from(best)
        with lock:
            # Re-winning while I'm already the leader (a lower replica just started an election)
            # isn't a leadership change, so the term stays. Any real change gets a new, higher term.
            if not (state["leader"] == me and state["term"] >= top_term):
                state["term"] = top_term + 1
            state["leader"] = me
            seq, term = state["seq"], state["term"]
            save()
        log_event(log, "LEADER", f"{me} is now the leader (term {term}, seq={seq})")
        start_coordinating(term)
        multicast(log, me, others, "COORDINATOR", {"leader": me, "seq": seq, "term": term}, timeout=1.0)

    def start_election(reason):
        threading.Thread(target=run_election, args=(reason,), daemon=True).start()

    # Followers: keep checking that the leader is alive
    def monitor_leader():
        time.sleep(0.5)  # give the other replicas a moment to start listening
        run_election("startup")
        while True:
            time.sleep(LEADER_CHECK_INTERVAL)
            leader = state["leader"]
            if leader == me or state["electing"]:
                continue
            if leader is None:
                run_election("no leader known")
                continue
            up = send_request(log, me, leader, METADATA_REPLICAS[leader], "HEALTH",
                              timeout=1.0, quiet=True)
            if up is None:
                log_event(log, "NODE", f"leader {leader} is SUSPECTED DOWN")
                with lock:
                    state["leader"] = None
                run_election(f"leader {leader} down")

    # ---------- Message handling ----------
    def route(mtype, p, req_id):
        if mtype == "HEALTH":
            with lock:
                return "ok", {"node": me, "leader": state["leader"], "term": state["term"],
                              "seq": state["seq"], "titles": len(state["titles"])}

        # Browse: return every title
        if mtype == "LIST":
            with lock:
                return "ok", {"replica": me, "titles": [summary(v) for v in state["titles"].values()]}

        # Search: match text against title or genre (case-insensitive)
        if mtype == "SEARCH":
            q = p.get("query", "").lower()
            with lock:
                hits = [summary(v) for v in state["titles"].values()
                        if q in v["title"].lower() or q in v["genre"].lower()]
            return "ok", {"replica": me, "query": q, "titles": hits}

        # Play: return the full entry, including where every chunk lives
        if mtype == "GET_MANIFEST":
            with lock:
                v = copy.deepcopy(state["titles"].get(p.get("video_id")))
            if v:
                v["replica"] = me
                return "ok", v
            return "error", {"error": "title not found"}

        # Writes: only the leader accepts them; others point the caller at the leader
        if mtype in ("ADD_TITLE", "SET_CHUNKS"):
            if state["leader"] != me:
                return "error", {"error": "not leader", "leader": state["leader"]}
            if mtype == "ADD_TITLE":
                entry = p["entry"]           # new upload from ingest
            else:
                with lock:                   # chunk locations changed (re-replication)
                    cur = copy.deepcopy(state["titles"].get(p["video_id"]))
                if not cur:
                    return "error", {"error": "title not found"}
                cur["chunks"] = p["chunks"]
                entry = cur
            seq, acks = leader_write(entry, req_id)
            return "ok", {"video_id": entry["video_id"], "seq": seq, "replicated_to": acks}

        # Mutual exclusion: only the leader coordinates locks (same "not leader" hint as writes)
        if mtype == "LOCK_REQUEST":
            return lock_request(p)
        if mtype == "LOCK_RELEASE":
            return lock_release(p)
        if mtype == "LOCK_STATUS":
            return "ok", lock_status()

        # Follower: apply a write the leader multicast to the group
        if mtype == "REPLICATE":
            seq, sender = p["seq"], p["from"]
            with lock:
                mine = state["seq"]
                if seq <= mine:
                    return "ok", {"seq": mine, "note": "already have it"}
                if seq == mine + 1:
                    state["titles"][p["entry"]["video_id"]] = p["entry"]
                    state["seq"] = seq
                    state["leader"] = sender
                    save()
                    return "ok", {"seq": seq}
            # We missed some writes (e.g. we were down), so copy the whole catalog instead
            log_event(log, "GAP", f"have seq={mine}, got seq={seq} from {sender}; syncing")
            sync_from(sender, req_id)
            return "ok", {"seq": state["seq"]}

        if mtype == "STATE":
            with lock:
                return "ok", {"node": me, "seq": state["seq"], "term": state["term"]}

        if mtype == "SYNC":
            with lock:
                return "ok", {"seq": state["seq"], "titles": copy.deepcopy(state["titles"])}

        # A lower replica started an election. Answer ok (I outrank you), then run my own.
        if mtype == "ELECTION":
            start_election(f"ELECTION from {p.get('from')}")
            return "ok", {"node": me, "answer": "OK"}

        # Someone announced they are the leader
        if mtype == "COORDINATOR":
            new = p["leader"]
            if NAMES.index(new) < prio:
                # A lower replica claims leadership, but I'm alive and outrank it: bully it
                start_election(f"lower replica {new} claimed leadership")
                return "ok", {"node": me, "note": "I outrank you"}
            with lock:
                old = state["leader"]
                state["leader"] = new
                state["term"] = max(state["term"], p.get("term", 0))
                myseq, term = state["seq"], state["term"]
                save()
            stop_coordinating(new)  # no-op unless I was the coordinator
            coordinator_seen.set()
            log_event(log, "LEADER", f"{new} is the leader (term {term}, was {old})")
            if p.get("seq") != myseq:  # I'm behind (or diverged): adopt the leader's catalog
                threading.Thread(target=sync_from, args=(new, req_id), daemon=True).start()
            return "ok", {"node": me, "seq": myseq, "term": term}

        return "error", {"error": f"unknown type {mtype}"}

    srv = make_server(METADATA_REPLICAS[me], me, route)
    log.info(f"STARTED on {METADATA_REPLICAS[me]} ({len(state['titles'])} titles, seq={state['seq']}, "
             f"term={state['term']} loaded)")
    threading.Thread(target=monitor_leader, daemon=True).start()
    srv.serve_forever()


if __name__ == "__main__":
    main()
