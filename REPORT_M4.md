# StreamSim: A Distributed Video-Streaming System
### Milestone 4: Logical Clocks, Leader Election, Mutual Exclusion and Event Ordering

**Course:** Distributed Systems  
**Milestone:** 4 (Coordination)  
**Team Members:** Rey Sioson, Reuben Cherian, Jacob Sabraw, Viktor Silaiev, Ariel Winkler, Jayden Woodall, Killian Nguyen  

---

## 1. Overview

Milestone 4 adds coordination to StreamSim. Every process now keeps a Lamport logical clock, every message carries a logical timestamp, and the elected metadata leader also acts as the lock coordinator for a shared resource that several processes update concurrently.

| Requirement | Where it is met |
|---|---|
| Each node maintains a logical clock | `LamportClock` in `common.py`; one `CLOCK` per process (gateway, 3 metadata replicas, 3 chunk nodes, broker, tracker, recommender, ingest, clients, edge workers) |
| Messages carry logical timestamps | Every request, reply and broker `NOTIFY` push has a `"lamport"` field, stamped in `send_request()`, the server `_Handler`, `subscribe()` and `broker.deliver()` |
| Leader election | Bully algorithm in `metadata.py`, now with persistent leadership **terms** |
| Mutual exclusion | Centralized algorithm: the elected leader is the lock coordinator (`LOCK_REQUEST` / `LOCK_RELEASE` in `metadata.py`, client side in `worker.py`) |
| Event ordering | Lock queue ordered by Lamport request timestamp; total order `(L, process)` over all logs in `event_order.py` |
| Shared resource that requires coordination | The **Trending Now ledger** `data/shared/trending.json` (`ledger.py`), updated by three edge workers |
| Logs showing ordered events | Every log line has an `L=` column; `python event_order.py` merges all logs into one Lamport-ordered timeline |
| Failure test with the leader / coordinator | `python run_all.py --mutex` and `python milestone4_demo.py`: the coordinator is killed while workers hold and wait for the lock |

New files: `worker.py`, `ledger.py`, `event_order.py`, `verify_mutex.py`, `milestone4_demo.py`. Changed files: `common.py`, `metadata.py`, `broker.py`, `gateway.py`, `client.py`, `config.py`, `run_all.py`, `demo_marshalling.py`. Every earlier test (`run_all.py --all`, `milestone3_demo.py`) still passes.

---

## 2. Logical-Clock Design

### 2.1 Choice: Lamport clocks

Every process keeps one **Lamport clock**, a single integer counter (`common.py`):

```python
class LamportClock:
    def tick(self):              # local event or send
        with self._lock:
            self._value += 1
            return self._value

    def update(self, received):  # receive
        with self._lock:
            self._value = max(self._value, int(received)) + 1
            return self._value

CLOCK = LamportClock()           # one per process
```

Each StreamSim service is a multi-threaded socket server, so the counter is guarded by a lock: two handler threads can never produce the same timestamp inside one process.

We chose Lamport clocks over vector clocks for three reasons:

1. **The mutual-exclusion queue needs a total order.** Lamport timestamps plus a tie-breaker (the process name) give every pair of events a definite order that all processes agree on. Vector clocks only give a partial order; concurrent requests would still need a tie-breaker.
2. **Membership is dynamic.** Edge workers, viewers and P2P peers come and go. A vector clock needs one entry per process, so its size and meaning change with membership. A Lamport timestamp is always one integer.
3. **Small messages.** One integer per message instead of N.

The trade-off: if `a` happened before `b` then `L(a) < L(b)`, but `L(a) < L(b)` alone does not prove that `a` happened before `b`. Lamport clocks cannot detect concurrency. Section 3.4 shows this in a real log.

### 2.2 What carries a timestamp

| Carrier | Field | Stamped in |
|---|---|---|
| Every request | `"lamport"` in `{"type", "req_id", "sender", "lamport", "payload"}` | `send_request()`, `subscribe()` |
| Every reply | `"lamport"` in `{"req_id", "status", "lamport", "data"}` | `_Handler.handle()` |
| Every pub-sub push | `"lamport"` in each `NOTIFY`, a fresh timestamp per subscriber | `broker.deliver()` |
| The shared ledger file | `"last_lamport"`: Lamport time of the last write | `worker.py` |
| Every log line | `L=<n>` column, the exact timestamp of the event the line records | `log_msg()`, `log_event()` |

A real request and reply as they appear on the TCP socket (captured by `milestone4_demo.py`, Part 1):

```text
request on the wire: {"type": "SEARCH", "req_id": "m4demo01", "sender": "m4-demo", "lamport": 86, "payload": {"query": "sci-fi"}}
reply on the wire:   {"req_id": "m4demo01", "status": "ok", "lamport": 242, "data": {"replica": "meta1", ...}}
```

The ledger file counts as a communication channel too. When a worker reads `trending.json` it applies the receive rule to `last_lamport`, so a write is always timestamped after the write it read. This keeps the ledger's write history in Lamport order even across a coordinator crash, when there is no message chain through a single coordinator (Section 7.2).

---

## 3. How Timestamps Are Updated

### 3.1 The three rules

| Event | Rule | Code |
|---|---|---|
| **Local event** (election won, lock granted, critical section entered, ledger written) | `C = C + 1` | `log_event()` ticks, then logs the event with its timestamp |
| **Send** (request, reply, `NOTIFY`) | `C = C + 1`, then attach `"lamport": C` to the message | `send_request()`, `_Handler` before writing the reply, `broker.deliver()` |
| **Receive** | `C = max(C, msg.lamport) + 1` | `_Handler` on every incoming request, `send_request()` on every reply, `subscribe()` on every push |

Heartbeats (`HEALTH`) follow the same rules but are not logged, so timestamps in a log can jump by more than one between lines. A failed send (`FAIL xx`) and a failed reply write are local events and also tick.

### 3.2 Worked example from a real run

One `SEARCH` request traced across three processes (`python event_order.py --id m4demo01`):

```text
L=86    23:50:55.842 m4-demo      SEND -> peer=gateway  id=m4demo01 {"type": "SEARCH", "payload": {"query": "sci-fi"}}
L=87    23:50:55.843 gateway      RECV <- peer=m4-demo  id=m4demo01 {"type": "SEARCH", "payload": {"query": "sci-fi"}}
L=88    23:50:55.843 gateway      SEND -> peer=meta1    id=m4demo01 {"type": "SEARCH", "payload": {"query": "sci-fi"}}
L=239   23:50:55.843 meta1        RECV <- peer=gateway  id=m4demo01 {"type": "SEARCH", "payload": {"query": "sci-fi"}}
L=240   23:50:55.843 meta1        SEND -> peer=gateway  id=m4demo01 {"status": "ok", "data": {"replica": "meta1", ...}}
L=241   23:50:55.844 gateway      RECV <- peer=meta1    id=m4demo01 {"status": "ok", "data": {"replica": "meta1", ...}}
L=242   23:50:55.844 gateway      SEND -> peer=m4-demo  id=m4demo01 {"status": "ok", "data": {"replica": "meta1", ...}}
L=243   23:50:55.844 m4-demo      RECV <- peer=gateway  id=m4demo01 {"status": "ok", "data": {"replica": "meta1", ...}}
```

Step by step:

1. The demo client's clock was 85. Sending ticks it to **86**, and the request carries `"lamport": 86`.
2. The gateway's clock was lower, so receiving gives `max(C, 86) + 1 = 87`. Forwarding to meta1 is a send: **88**.
3. meta1's clock was already **238** from election and replication traffic. Receiving gives `max(238, 88) + 1 = 239`. Its reply is a send: **240**.
4. The gateway receives `"lamport": 240` and jumps to `max(88, 240) + 1 = 241`, then replies at **242**.
5. The client receives 242 and moves to `max(86, 242) + 1 = 243`.

Every receive is larger than its matching send, even though the processes started with very different clock values.

### 3.3 Total order across processes

`event_order.py` sorts every line of every log by **(Lamport time, process name)**. Events that are causally related appear in causal order; events with the same `L` in different processes are concurrent, and the process name is an agreed tie-breaker. The lock coordinator uses the same idea for its queue: `(request timestamp, node name)`.

### 3.4 Lamport order is not wall-clock order

Two lines from the failure test (Section 8), in Lamport order:

```text
L=384   23:51:05.906 edge1        WANT    lock on trending (this L = my request timestamp)
L=384   23:51:05.808 edge2        RETRY   no lock coordinator reachable; keeping request L=373
```

Both events have `L=384`, and edge2's event happened about 100 ms *earlier* in real time. Neither caused the other, so they are concurrent; the total order places edge1 first only because of the name tie-breaker. This is the expected limitation of Lamport clocks (Section 2.1).

---

## 4. Leader-Election Algorithm: Bully with Terms

The metadata replicas `meta1 < meta2 < meta3` (priority order from `config.py`) elect a leader with the **Bully algorithm**, carried over from Milestone 2 and extended in this milestone:

1. A replica that starts up, or whose leader stops answering its 1.5 s heartbeat, sends `ELECTION` to every **higher** replica (multicast, 1 s timeout).
2. Any higher replica that answers `ok` takes over the election; the starter waits up to 3 s for a `COORDINATOR`.
3. A replica that hears from no higher replica **wins**. It asks every replica for its `STATE` (sequence number and **term**), copies the catalog from the most up-to-date replica if it is behind, picks `term = highest term seen + 1`, saves the term to `catalog.json`, and multicasts `COORDINATOR {leader, seq, term}`.
4. A restarted higher replica bullies its way back to leader the same way, with a new term.

**New in Milestone 4:**

- **Terms.** Every real change of leader gets a strictly higher term (1, 2, 3, ...), saved on disk so terms never go backwards after a crash. If the current leader simply re-wins (a lower replica started an election while it was alive), the term stays the same. Terms appear in `HEALTH`, `STATE` and `COORDINATOR`, and they are the first half of every fencing token (Section 5.4).
- **The leader is the lock coordinator.** Winning an election starts coordination; receiving a `COORDINATOR` from a higher replica stops it, and any requests queued at the old coordinator are answered `not leader` so the workers move to the new one.
- **Election events are timestamped local events** (`ELECT`, `LEADER`, `MUTEX`, `NODE` lines).

Startup election from the recorded run, in Lamport order:

```text
L=4     23:50:53.962 meta1        ELECT   starting election (startup); asking higher replicas ['meta2', 'meta3']
L=9     23:50:53.966 meta2        ELECT   starting election (ELECTION from meta1); asking higher replicas ['meta3']
L=13    23:50:53.966 meta3        ELECT   starting election (ELECTION from meta1); asking higher replicas []
L=28    23:50:53.973 meta3        LEADER  meta3 is now the leader (term 1, seq=0)
L=29    23:50:53.973 meta3        MUTEX   now lock coordinator (term 1)
L=33    23:50:53.974 meta1        LEADER  meta3 is the leader (term 1, was None)
L=34    23:50:53.974 meta2        LEADER  meta3 is the leader (term 1, was None)
L=39    23:50:53.977 meta3        ELECT   starting election (startup); asking higher replicas []
L=47    23:50:53.979 meta3        LEADER  meta3 is now the leader (term 1, seq=0)
L=48    23:50:53.979 meta3        MUTEX   still lock coordinator (term 1); queue and holder kept
```

meta1 starts an election; meta2 and meta3 answer `ok` and run their own. meta3 has no higher replica, so it wins term 1 and becomes the lock coordinator. When meta3's own startup election runs a moment later, it re-wins without a leadership change, so the term stays 1 and the lock state is kept.

---

## 5. Mutual-Exclusion Algorithm: Centralized, Coordinated by the Elected Leader

### 5.1 Why centralized

| | Centralized (chosen) | Ricart-Agrawala | Token ring |
|---|---|---|---|
| Messages per critical section | 3 (request, grant, release) | 2(N - 1) | 1 to unbounded (the token keeps circulating even when nobody needs it) |
| Needs to know all participants | No, only the leader | Yes, every process | Yes, the ring |
| One participant crashes | Its lease expires, others continue | Everyone blocks waiting for its reply | The token is lost and must be regenerated |
| Coordinator crashes | Handled by the existing Bully election | No coordinator | No coordinator |

StreamSim already elects a leader that serializes catalog writes, so making that leader the lock coordinator reuses an existing, tested failover path. Edge workers can join and leave without anyone else knowing about them, which Ricart-Agrawala and token ring would not allow. The weakness of the centralized algorithm (the coordinator is a single point of failure) is covered by election plus the lease and grace-period rules below.

### 5.2 Protocol

| Message | Sent by | Payload | Reply |
|---|---|---|---|
| `LOCK_REQUEST` | worker -> leader | `resource`, `node`, `req_ts` | Held open until granted: `{granted: true, token, lease, coordinator}`. After 15 s: `{granted: false, retry: true}`. Non-leader: `not leader` + leader hint |
| `LOCK_RELEASE` | worker -> leader | `resource`, `node`, `token` | `{released: true}`, or `released: false` if this coordinator never issued that token |
| `LOCK_STATUS` | anyone -> leader | none | holder, token, lease left, queue, term |

One update by an edge worker (`worker.py`):

1. **WANT.** Tick the clock. This event's timestamp is the **request timestamp** `req_ts`.
2. **REQUEST.** Send `LOCK_REQUEST{req_ts}` to the leader (found with the same `call_metadata(write=True)` routing that catalog writes use, which follows `not leader` hints).
3. **QUEUE / GRANT.** The coordinator puts the request in a priority queue keyed by `(req_ts, node)`. When the lock is free, the grace period is over and this request is at the head, it grants the lock with a fencing token `[term, n]` and a **4 s lease**, and replies.
4. **Critical section.** Read `trending.json`, add one play, write it back (Section 6).
5. **RELEASE.** Send `LOCK_RELEASE{token}`. The coordinator frees the lock and wakes the next request in Lamport order.

```mermaid
sequenceDiagram
    participant A as edge worker A
    participant B as edge worker B
    participant C as leader (lock coordinator)
    participant L as trending.json
    A->>C: LOCK_REQUEST req_ts=a
    C-->>A: GRANT token=[term, n] lease=4s
    B->>C: LOCK_REQUEST req_ts=b
    Note over C: B waits, queue sorted by (req_ts, name)
    A->>L: read, add 1, write with fence=[term, n]
    A->>C: LOCK_RELEASE token=[term, n]
    C-->>B: GRANT token=[term, n+1] lease=4s
    B->>L: read, add 1, write with fence=[term, n+1]
    B->>C: LOCK_RELEASE token=[term, n+1]
```

### 5.3 Ordering and fairness

Waiting requests are granted in **Lamport order of their request timestamps**, not in network-arrival order. This gives a fairness guarantee: once edge2's request has reached the coordinator, the coordinator's clock is past `req_ts(edge2)`. Every grant, release and reply after that carries a larger timestamp, so any worker that hears from the coordinator afterwards makes its *next* request with a larger timestamp. A request can be overtaken only by requests that were already causally "in flight" before it, so no worker starves.

### 5.4 Safety when processes fail

| Failure | What protects the shared resource |
|---|---|
| **Lock holder crashes** inside the critical section | The **lease**: the coordinator takes the lock back 4 s after granting it (`LEASE` log line) |
| **Coordinator crashes** while a worker holds the lock | The **grace period**: a *new* coordinator grants nothing for one lease (4 s) after taking over, so any lease from the old coordinator has run out first. The very first coordinator (term 1) skips the grace because no earlier coordinator ever existed |
| **Coordinator crashes** while workers are waiting | Their blocked `LOCK_REQUEST` connection closes. They ask the newly elected leader **with the same `req_ts`**, so the new coordinator rebuilds the queue in the original Lamport order |
| **Slow holder** (paused past its lease) | The holder checks its lease before writing and stops `LOCK_SAFETY_MARGIN` (1 s) early. **Fencing:** every locked write stores its token `[term, n]` in the ledger; a holder whose token is lower than the ledger's, or whose snapshot is out of date, aborts instead of writing |
| **Stale release** after failover | The new coordinator ignores a release for a token it never issued |

Settings in `config.py`: `LOCK_LEASE = 4.0`, `LOCK_WAIT = 15.0`, `LOCK_SAFETY_MARGIN = 1.0`, `SHARED_RESOURCE = "trending"`.

---

## 6. The Shared Resource: the Trending Now Ledger

`data/shared/trending.json` holds the play counts behind StreamSim's "Trending Now" row. Viewers read it through the gateway (`python client.py trending`). Three **edge workers** (`worker.py --name edge1/2/3`) each represent an edge server recording the plays it served:

```json
{
 "version": 22,
 "total_plays": 22,
 "plays": {"v004": 7, "v003": 5, "v001": 6, "v002": 4},
 "fence": [3, 4],
 "last_lamport": 739,
 "history": [{"worker": "edge2", "title": "v001", "L": 739, "token": [3, 4], "total": 22, "version": 22}]
}
```

(The ledger at the end of the recorded run. `history` is shortened here; the file keeps the newest 200 writes.)

**Why it needs coordination.** An update is a read-modify-write: read the file, add one play, write the whole file back. The file has no locking of its own, like a file on a shared network drive or an object in a storage bucket. If two workers overlap, both read the same counts and the second write silently erases the first update (a **lost update**). Each worker spends 0.4 s between reading and writing (recomputing the ranking), so overlaps are easy to see.

**Readers do not need the lock.** Writers write a temp file and rename it over the ledger, which is atomic, so a reader always sees one complete version. Only writers go through mutual exclusion.

**Proof of exclusion.** Every worker also appends `ENTER`, `COMMIT`, `ABORT` and `EXIT` records to `data/shared/trending.audit` with `O_APPEND`, so the operating system writes them in one real-time order. `verify_mutex.py` replays that trail: if a worker ENTERs while another is inside, that is an overlap. It also compares the number of committed updates with the ledger total.

### 6.1 The race without mutual exclusion

Same three workers, five updates each, run with `--no-lock` (`milestone4_demo.py`, Part 3):

```text
  [edge2] !! CONFLICT: edge1, edge3 also inside the critical section
  [edge1] L=4    WRITE v003 total 0->1  (no lock)
  [edge3] L=5    WRITE v001 total 0->1  (no lock)
  [edge2] L=5    WRITE v004 total 0->1  (no lock)
  [edge3] !! CONFLICT: edge2 also inside the critical section
  [edge1] !! CONFLICT: edge2, edge3 also inside the critical section
  [edge2] L=9    WRITE v001 total 1->2  (no lock)
  [edge3] L=10   WRITE v002 total 1->2  (no lock)
  [edge1] L=9    WRITE v004 total 1->2  (no lock)
  ...
  python verify_mutex.py
  workers:                       edge1, edge2, edge3
  updates committed (audit):     15   aborted: 0
  ledger total_plays:            5   -> lost updates: 10
  overlapping critical sections: 10
     edge3 entered while edge1 inside
     edge2 entered while edge1, edge3 inside
     edge3 entered while edge2 inside
     edge1 entered while edge2, edge3 inside
     edge3 entered while edge2 inside
  RESULT: FAIL: conflicting updates happened
```

All three workers wrote `total 0->1`, then all three wrote `total 1->2`: each one overwrote the others. 15 plays were recorded but only 5 survived. Note that the workers' Lamport timestamps stay small (L=4, 5, 9, 10) because, without the lock, they never exchange a single message.

---

## 7. Event Ordering and Logs Showing Ordered Events

### 7.1 The clock condition holds for every message

`python event_order.py --check` pairs every logged `SEND` with its `RECV` (matched by `req_id`, sender, receiver and message type) and checks `L(receive) > L(send)`:

```text
processes: 15  events: 819  messages paired: 246
PASS: 246/246 messages have receive L > send L (1 unpaired line(s) skipped: a peer crashed mid-message, or P2P peer aliases)
```

This is the whole recorded run (every process, including both lives of meta3). The one unpaired line is edge2's `LOCK_REQUEST` that meta3 received just before it was killed: meta3 logged the receive, but never replied, and edge2 logged a failure instead of a reply (Section 8.1).

### 7.2 Mutual exclusion in steady state, in Lamport order

Merged from five logs (`python event_order.py --grep "^(GRANT|QUEUE|WANT|ENTER|WRITE|RELEASE)"`):

```text
L=361   23:51:04.944 meta3        GRANT   trending -> edge2 (request L=340) token=[1, 4] lease=4s; still waiting=[edge1@L351]
L=362   23:51:05.100 edge3        WANT    lock on trending (this L = my request timestamp)
L=364   23:51:04.945 edge2        ENTER   critical section on trending token=[1, 4]
L=365   23:51:05.101 meta3        QUEUE   edge3 wants trending (request L=362); holder=edge2 queue=[edge1@L351, edge3@L362]
L=366   23:51:05.345 edge2        WRITE   v001 total 3->4 version=4 token=[1, 4]
L=370   23:51:05.348 meta3        RELEASE edge2 released trending (token [1, 4]); waiting=[edge1@L351, edge3@L362]
L=372   23:51:05.348 meta3        GRANT   trending -> edge1 (request L=351) token=[1, 5] lease=4s; still waiting=[edge3@L362]
L=375   23:51:05.349 edge1        ENTER   critical section on trending token=[1, 5]
L=376   23:51:05.533 meta3        QUEUE   edge2 wants trending (request L=373); holder=edge1 queue=[edge3@L362, edge2@L373]
L=377   23:51:05.750 edge1        WRITE   v004 total 4->5 version=5 token=[1, 5]
L=381   23:51:05.752 meta3        RELEASE edge1 released trending (token [1, 5]); waiting=[edge3@L362, edge2@L373]
L=383   23:51:05.752 meta3        GRANT   trending -> edge3 (request L=362) token=[1, 6] lease=4s; still waiting=[edge2@L373]
```

Every `ENTER ... WRITE` pair sits between a `GRANT` and the matching `RELEASE`, never overlapping another. The causal chain is visible in the timestamps: `WRITE (366) < RELEASE (370) < GRANT (372) < ENTER (375)`, because the release message carries edge2's clock to the coordinator and the grant carries the coordinator's clock to edge1. The queue is always sorted by request timestamp (`[edge1@L351, edge3@L362]`, then `[edge3@L362, edge2@L373]`).

The ledger's own write history is also checked: all 18 writes in the locked run have strictly increasing Lamport timestamps (L=333 ... L=580), and the fencing tokens always increase (`[1, 1] ... [2, 12]`), including across the coordinator crash.

---

## 8. Failure Tests Involving the Leader / Coordinator

### 8.1 Coordinator crash during mutual exclusion

**Setup** (`python run_all.py --mutex`, or Part 4 of `python milestone4_demo.py`): three edge workers make six locked updates each. After five updates, the leader and lock coordinator **meta3 is killed**. The Lamport-ordered timeline, from the same recorded run:

```text
L=383   23:51:05.752 meta3        GRANT   trending -> edge3 (request L=362) token=[1, 6] lease=4s; still waiting=[edge2@L373]
L=384   23:51:05.906 edge1        WANT    lock on trending (this L = my request timestamp)
L=384   23:51:05.808 edge2        RETRY   no lock coordinator reachable; keeping request L=373
L=386   23:51:05.753 edge3        ENTER   critical section on trending token=[1, 6]
L=388   23:51:06.153 edge3        WRITE   v002 total 5->6 version=6 token=[1, 6]
L=395   23:51:05.908 edge1        RETRY   no lock coordinator reachable; keeping request L=384
L=395   23:51:05.984 meta1        NODE    leader meta3 is SUSPECTED DOWN
L=396   23:51:05.984 meta1        ELECT   starting election (leader meta3 down); asking higher replicas ['meta2', 'meta3']
L=400   23:51:05.986 meta2        ELECT   starting election (ELECTION from meta1); asking higher replicas ['meta3']
L=417   23:51:05.989 meta2        LEADER  meta2 is now the leader (term 2, seq=4)
L=418   23:51:05.989 meta2        MUTEX   now lock coordinator (term 2); waiting 4s grace so any lease from the old coordinator expires
L=422   23:51:05.991 meta1        LEADER  meta2 is the leader (term 2, was None)
L=423   23:51:05.990 gateway      NODE    meta3 is now SUSPECTED DOWN
L=427   23:51:06.156 meta2        RELEASE ignored release of trending from edge3 (token [1, 6]): not the current holder here (lease expired or coordinator changed)
L=430   23:51:06.257 edge3        WANT    lock on trending (this L = my request timestamp)
L=433   23:51:06.258 meta2        QUEUE   edge3 wants trending (request L=430); holder=None queue=[edge3@L430]
L=435   23:51:06.309 meta2        QUEUE   edge2 wants trending (request L=373); holder=None queue=[edge2@L373, edge3@L430]
L=437   23:51:06.410 meta2        QUEUE   edge1 wants trending (request L=384); holder=None queue=[edge2@L373, edge1@L384, edge3@L430]
L=448   23:51:09.989 meta2        GRANT   trending -> edge2 (request L=373) token=[2, 1] lease=4s; still waiting=[edge1@L384, edge3@L430]
L=451   23:51:09.990 edge2        ENTER   critical section on trending token=[2, 1]
L=453   23:51:10.391 edge2        WRITE   v002 total 6->7 version=7 token=[2, 1]
L=457   23:51:10.394 meta2        RELEASE edge2 released trending (token [2, 1]); waiting=[edge1@L384, edge3@L430]
L=459   23:51:10.394 meta2        GRANT   trending -> edge1 (request L=384) token=[2, 2] lease=4s; still waiting=[edge3@L430]
```

How edge2 noticed (all lines for its request `id=cf628b52`):

```text
L=374   23:51:05.532 edge2        SEND -> peer=meta3    id=cf628b52 {"type": "LOCK_REQUEST", "payload": {"resource": "trending", "node": "edge2", "req_ts": 373}}
L=375   23:51:05.532 meta3        RECV <- peer=edge2    id=cf628b52 {"type": "LOCK_REQUEST", "payload": {"resource": "trending", "node": "edge2", "req_ts": 373}}
L=375   23:51:05.806 edge2        FAIL xx peer=meta3    id=cf628b52 {"type": "LOCK_REQUEST", "error": "connection closed by peer"}
L=377   23:51:05.806 meta2        RECV <- peer=edge2    id=cf628b52 {"type": "LOCK_REQUEST", "payload": {"resource": "trending", "node": "edge2", "req_ts": 373}}
L=378   23:51:05.806 meta2        SEND -> peer=edge2    id=cf628b52 {"status": "error", "data": {"error": "not leader", "leader": "meta3"}}
L=381   23:51:05.807 meta1        RECV <- peer=edge2    id=cf628b52 {"type": "LOCK_REQUEST", "payload": {"resource": "trending", "node": "edge2", "req_ts": 373}}
L=382   23:51:05.807 meta1        SEND -> peer=edge2    id=cf628b52 {"status": "error", "data": {"error": "not leader", "leader": "meta3"}}
```

edge2's request was waiting inside meta3 when meta3 died, so the open connection closed immediately. edge2 tried the other replicas within a millisecond; they had not yet noticed the crash and still pointed at meta3, so edge2 logged `RETRY` and kept asking.

**What the log shows:**

1. **The crash.** meta3 is killed between 23:51:05.752 (its last grant, token `[1, 6]` to edge3) and 23:51:05.806 (edge2's waiting connection closes). edge2, waiting with request L=373, and edge1, which asks a moment later, cannot reach any coordinator (`RETRY`).
2. **The holder finishes safely.** edge3 already held a valid lease, so it completes its write (`v002 total 5->6`, L=388) inside the lease. Its release goes to the new leader, which correctly ignores it (L=427).
3. **Election.** meta1's heartbeat to meta3 fails about 0.2 s after the crash (L=395). The Bully election runs and **meta2 wins term 2** within 5 ms (L=417). It becomes the lock coordinator and starts the **4 s grace period** (L=418).
4. **Requests keep their place.** edge2 and edge1 re-send their requests with their *original* timestamps (L=373 and L=384).
5. **Lamport order beats arrival order.** At meta2 the requests **arrived** as edge3 (L=430), edge2 (L=373), edge1 (L=384). They were **granted** as edge2, edge1, edge3: sorted by request timestamp.
6. **Grace period.** meta2's first grant is at 23:51:09.989, exactly 4.0 s after it took over, so edge3's old lease (granted at 05.752) had expired well before anyone else could enter.
7. **Fencing tokens keep increasing** across the change of coordinator: `[1, 6]` then `[2, 1]`, `[2, 2]`, ...

**Result after all workers finished** (`python verify_mutex.py`):

```text
  workers:                       edge1, edge2, edge3
  updates committed (audit):     18   aborted: 0
  ledger total_plays:            18   -> lost updates: 0
  overlapping critical sections: 0
  write history Lamport order:   strictly increasing over 18 write(s) (L=333 ... L=580)
  fencing tokens:                always increasing ([1, 1] ... [2, 12])
  per title:                     {'v001': 5, 'v002': 4, 'v003': 4, 'v004': 5}
  RESULT: PASS: mutual exclusion held, no update was lost
```

Compared with the unprotected run in Section 6.1 (15 committed, 5 kept, 10 overlaps), the same workload with mutual exclusion kept every update, **even though the coordinator crashed in the middle**.

### 8.2 The old leader returns (leader replacement)

meta3 is restarted. It outranks meta2, so it wins a new election with **term 3**, and meta2 steps down as coordinator. As a *new* coordinator, meta3 waits out the grace period before its first grant:

```text
L=637   23:51:19.104 meta3        ELECT   starting election (startup); asking higher replicas []
L=646   23:51:19.109 meta3        LEADER  meta3 is now the leader (term 3, seq=4)
L=647   23:51:19.109 meta3        MUTEX   now lock coordinator (term 3); waiting 4s grace so any lease from the old coordinator expires
L=651   23:51:19.110 meta1        LEADER  meta3 is the leader (term 3, was meta2)
L=652   23:51:19.110 meta2        MUTEX   no longer lock coordinator; meta3 takes over
L=653   23:51:19.110 meta2        LEADER  meta3 is the leader (term 3, was meta2)
L=690   23:51:23.109 meta3        GRANT   trending -> edge1 (request L=2) token=[3, 1] lease=4s; still waiting=[edge2@L2]
L=701   23:51:23.514 meta3        GRANT   trending -> edge2 (request L=2) token=[3, 2] lease=4s; still waiting=[]
```

(edge1 and edge2 are new worker processes here, so both request at L=2; the tie is broken by name.) After four more updates the verifier still reports `22 committed, 22 in the ledger, 0 overlaps, fencing tokens [1, 1] ... [3, 4]`.

### 8.3 Lock holder crash (lease expiry)

A separate run: edge3 is started with `--crash-in-cs 2`, so it exits while holding the lock and never releases it. The coordinator stays up:

```text
L=375   23:52:32.504 meta3        GRANT   trending -> edge3 (request L=357) token=[1, 3] lease=4s; still waiting=[]
L=378   23:52:32.505 edge3        ENTER   critical section on trending token=[1, 3]
L=379   23:52:32.699 meta3        QUEUE   edge1 wants trending (request L=376); holder=edge3 queue=[edge1@L376]
L=380   23:52:32.505 edge3        CRASH   simulated crash inside the critical section, holding token=[1, 3]
L=397   23:52:36.504 meta3        LEASE   edge3's lease on trending expired (token [1, 3]); taking the lock back
L=398   23:52:36.504 meta3        GRANT   trending -> edge1 (request L=376) token=[1, 4] lease=4s; still waiting=[]
L=401   23:52:36.505 edge1        ENTER   critical section on trending token=[1, 4]
```

Exactly 4 s after the grant, the coordinator reclaims the lock and edge1 continues. The verifier reports `5 committed, 5 in the ledger, 0 overlaps`.

---

## 9. How to Run

| Command | What it shows |
|---|---|
| `python milestone4_demo.py --pause` | Guided demo for the video (starts its own cluster). Parts 1 to 6: timestamps, election, race, mutual exclusion with coordinator crash, evidence, leader replacement |
| `python run_all.py --mutex` | Same scenario as a non-interactive test, alongside the earlier tests (`--all` runs everything) |
| `python worker.py --name edge1 [--no-lock] [--crash-in-cs K]` | One edge worker, with the cluster running (`run_all.py --keep`) |
| `python verify_mutex.py` / `--reset` | Check (or reset) the shared ledger and its audit trail |
| `python event_order.py` | Merged Lamport-ordered timeline of every log. Options: `--check` (clock condition), `--id REQ`, `--grep REGEX`, `--tail N`, `--logs DIR` |
| `python client.py trending` | Read the shared ledger through the gateway |

---

## 10. Known Limitations

- **Leases assume bounded delays and similar clock rates** (the partially synchronous model from Section 4.2 of the design). A holder that pauses longer than its safety margin between its lease check and its write could still write late. The ledger's fencing token and version check catch most of these cases, but a real system would have the *storage service* reject stale tokens atomically.
- **Lock state is not replicated.** A new coordinator rebuilds its queue from re-sent requests and must wait one lease (4 s) before granting. Replicating grants to followers would remove that pause.
- **No majority quorum** (same as Milestone 2): a network partition could create two leaders, and so two coordinators. Partitions remain out of scope.
- **Lamport clocks cannot detect concurrency** (Section 3.4). Vector clocks would, at the cost of larger messages and fixed membership.
- **Clocks restart at 0 when a process restarts.** This is safe because the first message it receives moves its clock past every causally earlier event. Leadership terms, which must never go backwards, are saved on disk.
