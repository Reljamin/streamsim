# Milestone 4 Video Guide

## Setup

1. Stop any running cluster (Ctrl+C in the `run_all.py --keep` terminal).
2. Make the terminal as wide as possible (lines are about 100 characters). In VS Code, maximize the terminal panel and close the sidebar and chat panel.
3. Run:

       python3 milestone4_demo.py --pause

   It starts its own cluster, then waits for ENTER before each part, so you can explain the banner first. The whole run takes about a minute plus your talking time.

## What each part shows (maps to the video requirements)

| Part | Video requirement | Point at |
|---|---|---|
| 1 | **Logical timestamps in messages** | The raw request and reply on the wire, each with a highlighted `"lamport": <n>` field. Then the 8 trace lines: L goes up on every hop, and at the metadata replica it jumps far ahead because that replica's clock was already higher (receive rule: max + 1). Numbers differ on every run. |
| 2 | **Leader election** | `ELECT` lines from meta1, meta2, meta3, then `LEADER meta3 is now the leader (term 1)` and `MUTEX now lock coordinator`. The three `leader=meta3 term=1` lines. |
| 3 | **Conflicting operations without coordination** | `!! CONFLICT` lines, every worker writing `total 0->1`, then `lost updates: 10` and `RESULT: FAIL`. |
| 4 | **Mutual-exclusion example** + **Leader failure / replacement** | `>` lines are the coordinator: `GRANT edge2 (request L=...) waiting=[...]` shows the Lamport-ordered queue. Then the red `KILLING` line, workers saying "coordinator unreachable ... SAME request L=...", `NODE leader meta3 is SUSPECTED DOWN`, `LEADER meta2 ... (term 2)`, the 4 s grace pause, and grants from meta2 with tokens `[2, n]`. At the end: requests **ARRIVED** in one order and were **GRANTED** in Lamport order. |
| 5 | **Evidence that conflicting operations are prevented** | `lost updates: 0`, `overlapping critical sections: 0`, `RESULT: PASS`, then `PASS: N/N messages have receive L > send L`, then the Trending list. |
| 6 | **Leader replacement** | meta3 restarts and wins term 3, meta2 says `no longer lock coordinator`, meta3 waits the grace period and grants with tokens `[3, n]`. |

## Optional: show the logs

After the demo, in the same terminal:

    python3 event_order.py --grep "^(GRANT|LEADER|MUTEX|NODE)"     # coordinator events in Lamport order
    python3 event_order.py --id m4demo01                           # the Part 1 request across services
    open logs/meta2.log                                            # a raw log with the L= column
