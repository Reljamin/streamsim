# StreamSim: Distributed Video Streaming

All communication uses TCP sockets (newline-delimited JSON).

## Requirements

- Python 3.8 or newer
- No external dependencies are required.

## Starting the Services

The easiest way to start the complete system is:

    python run_all.py --keep

This starts:

- API Gateway
- Metadata Replicas 1, 2 and 3 (they elect a leader)
- Chunk Nodes 1, 2 and 3
- Pub-Sub Broker
- Peer Tracker
- Recommendation Service
- A viewer ("alice") subscribed to new releases and her recommendations

It also runs the ingest service to upload the sample videos. Every run starts fresh (`logs/` and `data/` are deleted first).

Once the services are running, open another terminal to use the client:

    python client.py browse
    python client.py search sci-fi
    python client.py play v003
    python client.py --user bob play v002 --seed 60     # watch, then share chunks as a P2P peer
    python client.py --user carol play v002             # gets chunks from bob
    python client.py --user carol listen                # print notifications as they arrive
    python ingest.py v005 "Neon Tide" sci-fi 2026       # upload a new title (triggers a NEW RELEASE)
    python client.py trending                           # the shared Trending ledger (Milestone 4)

## Test Cases

### Test 1: Normal Operation

Run:

    python run_all.py

Expected result:

- All services start, and the three metadata replicas elect `meta3` as leader.
- Four sample videos are added. Alice receives a **NEW RELEASE** notification for each one.
- The client can browse and search the catalog (different replicas answer different reads).
- Video chunks are retrieved and verified successfully.
- After alice plays a sci-fi title, the recommender pushes **RECOMMENDED: Starlight Rangers** to her.

### Test 2: Chunk Node Failure + Re-replication

Run:

    python run_all.py --fail chunk2

Expected result:

- chunk2 is stopped during the test.
- The client continues retrieving video chunks from the remaining replicas.
- After chunk2 has been down for 5 s, the gateway copies its chunks onto the other nodes (`REPAIR` in `logs/gateway.log`).
- A second node is then killed. Every title still plays from the one remaining node, because the lost copies were re-created.

### Test 3: Metadata Leader Failure (Leader Election)

Run:

    python run_all.py --kill-leader

Expected result:

- The leader (`meta3`) is killed. Searches keep working immediately, because followers can serve reads.
- The followers detect the failure and run a Bully election. `meta2` becomes the leader.
- A new title is uploaded. The write goes to `meta2`, which multicasts it to the other replica.
- `meta3` is restarted. It copies the catalog it missed, wins the election again, and has all 5 titles.

### Test 4: Peer-to-Peer Distribution

Run:

    python run_all.py --p2p

Expected result:

- bob watches a video and stays online as a seeder. mallory does the same but sends **corrupted** chunks.
- carol plays the video and gets all 4 chunks from peers. mallory's bad chunk fails the SHA-256 check and is rejected, and carol ignores her after that.
- bob and mallory crash. dave plays the same video, and the client falls back to the storage nodes.

### Test 5: Everything

    python run_all.py --all

(Includes Test 7 below.)

### Test 6: Manual Client Requests

Run:

    python run_all.py --keep

In another terminal, run any of the client commands above.

The message exchanges can also be viewed in:

    logs/

### Test 7: Mutual Exclusion + Coordinator Failure (Milestone 4)

Run:

    python run_all.py --mutex

Expected result:

- Three edge workers update the shared Trending ledger **without** the lock: `CONFLICT` lines, and `verify_mutex.py` reports lost updates (e.g. 15 committed, 5 kept) and `RESULT: FAIL`.
- The same workload **with** the lock: every update is granted by the leader in Lamport order.
- The leader (`meta3`) is killed mid-run. `meta2` wins the election (term 2), waits a 4 s grace period, and grants the waiting requests in their original Lamport order. `verify_mutex.py` reports 0 lost updates, 0 overlaps, `RESULT: PASS`.
- `meta3` restarts and takes over again (term 3).
- `event_order.py --check` reports every message with receive L > send L.

## Processes
| File | Port | Role |
|---|---|---|
| `gateway.py` | 7000 | Client entry point, routing, manifests, heartbeats, re-replication |
| `metadata.py --name metaN` | 7101–7103 | Replicated catalog; Bully leader election; leader multicasts writes |
| `chunk_node.py --name chunkN` | 7201–7203 | Chunk storage |
| `broker.py` | 7300 | Pub-sub broker (topics `new-releases`, `plays`, `recs.<user>`) |
| `tracker.py` | 7400 | P2P tracker: which peer has which chunk |
| `recommender.py` | (none) | Subscribes to `plays` and `new-releases`; publishes `recs.<user>` |
| `ingest.py` | (none) | Uploads videos (chunks, then metadata leader, then `new-releases`) |
| `client.py` | random port when seeding | Viewer: browse/search/play/listen/trending; also a P2P peer |
| `worker.py --name edgeN` | (none) | Milestone 4 edge worker: updates the shared Trending ledger under the distributed lock |

Shared code lives in `common.py` (Lamport clock, marshalling, request-reply, multicast, pub-sub subscribe, logging), `ledger.py` (the shared Trending ledger) and `config.py` (addresses, replication factor, timeouts, lock lease).

Output:
- `logs/<process>.log` holds timestamped message logs.
- `data/` holds the chunks and one `catalog.json` per metadata replica.

Design writeup: `DESIGN.md`.


---

## Milestone 3: P2P Ring Integration

### Overview

Milestone 3 adds a peer-to-peer ring overlay to StreamSim.
The overlay allows viewers to discover video chunks through
other peers while keeping the original streaming services.

The existing API gateway, metadata replicas, storage nodes,
and publish-subscribe broker remain unchanged.

### Overlay Network

Peers are organized alphabetically into a logical ring.

Example:

peer-alice -> peer-bob -> peer-carol -> peer-dave
     ^                                      |
     |______________________________________|

The tracker maintains peer membership. Video chunk lookup
requests are forwarded between peers instead of being
resolved by the tracker.

### Peer Joining and Leaving

- ANNOUNCE: Registers a peer with the tracker.
- PEERS: Retrieves the active peer membership list.
- LEAVE: Removes a peer from the network.
- OVERLAY_LOOKUP: Searches for a chunk through other peers.

Peers that become unreachable can be skipped during lookup.
Inactive peer registrations also expire after the configured
timeout.

### Resource Discovery

1. The viewer requests the video manifest from the gateway.
2. The viewer obtains an entry peer from the tracker.
3. The entry peer checks its local chunk cache.
4. If the chunk is unavailable, the request is forwarded.
5. The process continues until a peer finds the chunk.
6. The viewer downloads the chunk directly from that peer.
7. SHA-256 verifies the downloaded data.
8. Storage nodes provide fallback if lookup fails.

### Requirements

- Python 3.8 or newer
- No additional Python dependencies

### Running the Demonstration

First, start the original StreamSim services:

    python run_all.py --keep

Open another terminal and run:

    python milestone3_demo.py

The demonstration includes:

- Starting multiple peers
- A fourth peer joining
- Lookup requests routed through the ring
- Video chunks discovered through peers
- A peer leaving the network
- Playback after a peer leaves

### Manual Overlay Playback

To enable overlay discovery:

    python client.py --user eve play v002 --overlay

To use the original tracker-based lookup:

    python client.py --user eve play v002

### Logging

Overlay events are recorded in the logs/ directory.

Important events include:

- OVERLAY START
- OVERLAY VISIT
- OVERLAY FORWARD
- OVERLAY HIT
- OVERLAY FOUND
- OVERLAY FAILURE
- OVERLAY NOT_FOUND

### Compatibility

Milestone 3 introduces optional overlay functionality.

All existing Milestone 1 and 2 commands remain available,
including normal playback, P2P sharing, leader election,
and storage-node failure recovery.


---

## Milestone 4: Coordination (Logical Clocks, Leader Election, Mutual Exclusion)

### Overview

- **Logical clocks.** Every process keeps a Lamport clock (`LamportClock` in `common.py`). Every request, reply and pub-sub push carries `"lamport": <n>`, and every log line shows `L=<n>`.
- **Leader election.** The Bully election among `meta1 < meta2 < meta3` now numbers each leadership change with a **term** (saved on disk).
- **Mutual exclusion.** Centralized algorithm: the elected leader is the **lock coordinator**. Requests are queued by Lamport request timestamp, grants carry a fencing token `[term, n]` and a 4 s lease, and a new coordinator waits one lease before its first grant.
- **Shared resource.** `data/shared/trending.json`, the Trending Now play counts, updated by three edge workers with read-modify-write.
- **Event ordering.** `event_order.py` merges every log into one timeline sorted by (Lamport time, process) and checks receive L > send L for every message.

Full write-up: `REPORT_M4.md` (print-ready: `REPORT_M4.html`).

### Running the Demonstration (for the video)

Stop any running cluster first, then:

    python milestone4_demo.py --pause

It starts its own cluster quietly (all logs still go to `logs/`) and walks through six parts, waiting for ENTER before each one. Without `--pause` it runs straight through in about a minute. Recording notes: `M4_VIDEO_GUIDE.md`.

### Manual Commands

With `python run_all.py --keep` running in another terminal:

    python verify_mutex.py --reset                       # empty the shared ledger
    python worker.py --name edge1 --no-lock &            # three workers WITHOUT the lock
    python worker.py --name edge2 --no-lock &
    python worker.py --name edge3 --no-lock
    python verify_mutex.py                               # lost updates, overlaps, RESULT: FAIL

    python verify_mutex.py --reset
    python worker.py --name edge1 &                      # three workers WITH the lock
    python worker.py --name edge2 &
    python worker.py --name edge3
    python verify_mutex.py                               # RESULT: PASS

    python worker.py --name edge3 --crash-in-cs 2        # crash while holding the lock (lease expiry)
    python event_order.py --grep "^(GRANT|LEASE|LEADER)" # coordinator events in Lamport order
    python event_order.py --check                        # clock condition on every message
    python client.py trending                            # read the ledger through the gateway

### New Message Types

| Service | Types |
|---|---|
| Metadata leader (lock coordinator) | `LOCK_REQUEST {resource, node, req_ts}`, `LOCK_RELEASE {resource, node, token}`, `LOCK_STATUS` |
| Gateway | `TRENDING` |

### Logging

Every line now has the Lamport time of its event, for example:

    23:51:05.752 L=383  meta3    GRANT   trending -> edge3 (request L=362) token=[1, 6] lease=4s; still waiting=[edge2@L373]

Important events: `ELECT`, `LEADER`, `MUTEX`, `QUEUE`, `GRANT`, `RELEASE`, `LEASE` (coordinator); `WANT`, `ENTER`, `WRITE`, `EXIT`, `RETRY`, `CONFLICT`, `ABORT` (workers).

### Compatibility

All Milestone 1 to 3 commands and tests still work (`run_all.py --all`, `milestone3_demo.py`). Tested on Python 3.9 and 3.13.
