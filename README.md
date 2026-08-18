# Raft-Consensus — Distributed Consensus over a Lossy Network in Go

A from-scratch implementation of the Raft consensus algorithm (leader election, log
replication, commit safety) running on a simulated network with configurable packet
loss and random delivery delays — plus fault injection: the elected leader is killed
mid-run, the cluster re-elects, the dead node revives and catches up.

## What the simulation proves

```
t=17  node 3 becomes leader term 1
t=150 KILLED leader node 3
t=171 node 0 becomes leader term 4     <- automatic failover
t=250 REVIVED node 3                   <- rejoins, catches up
committed prefix consistent across all nodes: true
```

67 client commands submitted through leader changes and 10% packet loss; every node
ends with an identical committed log prefix — the core Raft safety guarantee, verified
programmatically every run.

## Packet-loss stress test

| Drop rate | Mean ticks to elect first leader |
|---|---|
| 0% | 20.1 |
| 10% | 23.0 |
| 20% | 26.7 |
| 30% | 39.2 |
| 40% | 49.3 |
| 50% | 80.9 |

Election still converges at 50% packet loss — randomised election timeouts prevent
split votes from repeating forever, exactly as the Raft paper argues.

## What is implemented

- Randomised election timeouts, RequestVote with log up-to-dateness check
- AppendEntries with prev-index/prev-term consistency check and conflict rollback
  (nextIndex decrement on rejection)
- Majority commit advancement with the current-term restriction (figure 8 safety
  rule from the paper)
- Message-level network simulation: drops, random delays, no goroutine
  nondeterminism - fully reproducible with seeds
- Fault injection: node kill, node revival, automatic log catch-up

## How to run

```bash
go run src/raft.go
```

## Future work

Persistent state and crash-recovery semantics, snapshotting/log compaction,
membership changes, Jepsen-style linearizability checking.
