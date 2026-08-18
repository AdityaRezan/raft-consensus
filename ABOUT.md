# About Raft-Consensus

## What this project is

Raft is the consensus algorithm behind etcd, Consul and CockroachDB - it lets a
cluster of unreliable machines agree on a single ordered log of commands. This
implementation builds the full protocol in Go and torture-tests it on a simulated
lossy network, verifying the safety property that matters: no two nodes ever
disagree about a committed entry.

## Design choice: simulated time instead of goroutines

Real Raft implementations run on wall-clock timers and network sockets, which makes
bugs irreproducible. Here the network is a discrete-event simulation: messages are
queued with random delays, dropped with probability p, and delivered on ticks. Every
run with the same seed is identical - a heisenbug becomes a regular bug you can
replay. This is the same reason FoundationDB and TigerBeetle test with deterministic
simulation.

## How the pieces work

Election: followers count down a randomised timeout (10-19 ticks); on expiry they
become candidates, increment the term and request votes. A vote is granted only if
the candidate's log is at least as up-to-date - this is what prevents a stale node
from becoming leader and destroying committed entries.

Replication: the leader tracks nextIndex per follower. AppendEntries carries the
term of the entry preceding the new ones; a follower that disagrees rejects, the
leader decrements nextIndex and retries - walking back until logs match, then
overwriting divergent suffixes.

Commit: the leader advances commitIndex to the highest index replicated on a
majority - but only for entries from its own term (the paper's figure 8 rule,
which prevents a subtle double-commit anomaly).

## What the experiment shows

1. Failover works: killing the leader at t=150 produces a new leader within about
   20 ticks, and the cluster keeps accepting commands.
2. Recovery works: the revived node rolls back its stale suffix and replays the
   winner's log via the nextIndex walk-back.
3. Safety holds: after 400 ticks of chaos the committed prefixes of all five nodes
   are byte-identical - checked by code, not by eyeball.
4. Liveness degrades gracefully: elections converge even at 50% packet loss, only
   4x slower, because randomised timeouts eventually give one candidate a quiet
   window.

## Questions this project can answer

1. Why are election timeouts randomised?
   If all followers timed out together, every election would split the vote
   forever. Randomisation makes one node move first with high probability.

2. Why can a leader only commit entries from its own term?
   An old-term entry replicated to a majority can still be overwritten by a later
   leader (Raft paper figure 8). Committing it indirectly - via a new own-term
   entry on top - closes that window.

3. Why does the nextIndex walk-back terminate?
   Index 0 precedes everything; in the worst case the leader walks back to the
   log start and replays everything, so divergence is always repaired.
