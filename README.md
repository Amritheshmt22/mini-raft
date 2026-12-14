# mini-raft

The Raft consensus algorithm in Go: leader election and log replication, with an
in-memory network so you can watch a five-node cluster elect a leader, replicate
commands, lose that leader and keep going. 11 tests, all passing under `-race`.

```
$ go run ./cmd/raftdemo
started 5 nodes: [n1 n2 n3 n4 n5]

elected n1 on term 1
  node state      term  commit   applied
  n1   leader     1     1        []
  n2   follower   1     0        []
  ...

proposing [set x=1 set y=2 set z=3] to n1
  "set x=1" written at log index 2
  "set y=2" written at log index 3
  "set z=3" written at log index 4

after replication:
  node state      term  commit   applied
  n1   leader     1     4        [set x=1 set y=2 set z=3]
  n2   follower   1     4        [set x=1 set y=2 set z=3]
  n3   follower   1     4        [set x=1 set y=2 set z=3]
  n4   follower   1     4        [set x=1 set y=2 set z=3]
  n5   follower   1     4        [set x=1 set y=2 set z=3]

crashing n1
elected n2 on term 4

final state (the crashed node still shows its last known view):
  n1   leader     1     4        [set x=1 set y=2 set z=3]
  n2   leader     4     6        [set x=1 set y=2 set z=3 set w=4]
  n3   follower   4     6        [set x=1 set y=2 set z=3 set w=4]
  n4   follower   4     6        [set x=1 set y=2 set z=3 set w=4]
  n5   follower   4     6        [set x=1 set y=2 set z=3 set w=4]
```

## What it does

- **Leader election.** Followers wait a randomised timeout; the first one to
  time out becomes a candidate, bumps the term and asks for votes. A majority
  wins. Randomised timeouts are what stop every node campaigning at once.
- **Log replication.** The leader appends each command to its log and sends the
  missing suffix to every follower with `AppendEntries`, which also carries the
  term and index of the entry just before it so the follower can check it is
  consistent.
- **Commit rule.** An entry is committed once a majority has stored it *and* it
  comes from the leader's current term. Committed entries are applied in order.
- **Log repair.** A follower whose entry at an index came from a different term
  rejects the append; the leader steps back and retries until the logs line up,
  and the conflicting suffix is truncated.
- **Failover.** Kill the leader and the survivors elect a new one on a higher
  term, which forces the old leader to step down the moment it hears from
  anyone.

## How it works

```
                    ┌─────────────────────────────┐
   follower ──timeout──▶ candidate ──majority──▶ leader
      ▲                     │                     │
      │                     │ no majority         │ heartbeat / append
      └────higher term──────┴─────────────────────┘
```

**Terms are the whole trick.** Every message carries the sender's term. A node
that sees a higher term immediately becomes a follower and forgets its vote.
A node votes at most once per term. Together those two rules make it impossible
for two leaders to exist in the same term, which is the property everything
else rests on.

**Votes are conditional on log freshness.** A voter refuses a candidate whose
last entry has a lower term (or the same term and a shorter log) than its own.
Without that rule, a node that was partitioned during a burst of writes could
become leader and silently erase committed entries.

**AppendEntries is a consistency check, not just a write.** It carries
`prevLogIndex`/`prevLogTerm`. If the follower's log does not have that entry,
it rejects and sends back a hint; the leader decrements `nextIndex` for that
peer and retries. A rejected append with `prevLogIndex` before the conflict
point also truncates whatever came after, which is how a follower's divergent
suffix gets repaired.

**Committing needs a current-term entry.** Counting replicas is only safe for
entries from the leader's own term; an older entry that happens to be on a
majority might still be overwritten by a future leader. That is why
`becomeLeader` appends an empty no-op entry for the new term - it lets the new
leader commit everything before it.

**Logical clocks keep the tests deterministic-ish.** Nothing here uses wall
clock timers: `Tick()` advances a counter, and a node times out after a
randomised number of ticks. Tests drive the ticks themselves, so an election
takes milliseconds and a test never sleeps for a real 300 ms timeout.

## Key files

| File | What is inside |
| --- | --- |
| `raft/node.go` | The state machine: roles, terms, the log, `Tick`, `HandleMessage`, `Propose`, `advanceCommit`. |
| `raft/network.go` | In-memory transport: node registry, asynchronous delivery, and a `Block`/`Unblock` pair used to simulate partitions and crashes. |
| `raft/node_test.go` | 11 tests: single-node election, one leader per cluster, replication, one vote per term, stale candidate refused, conflicting entry replaced, step-down on higher term, partitioned node cannot win, leader failure and re-election, non-leader rejects proposals. |
| `cmd/raftdemo/main.go` | The five-node demo above. |
| `go.mod` | Module definition. No dependencies. |

## How to run

Needs Go 1.22 or newer.

```bash
go test ./...            # the 11 tests
go test -race ./...      # the tests with the race detector
go run ./cmd/raftdemo    # the five-node demo
```

## What I learned

- **Consensus is mostly about what you refuse to do.** Refusing a stale vote,
  refusing a log that is behind, refusing to commit an entry from an old term -
  the safety comes from the refusals, not from the happy path.
- **A cluster of one is a special case worth handling explicitly.** My first
  version had a single node campaign forever, because it never received a vote
  response from anyone and never checked whether it already had a majority.
  The test failed in one line and the fix is three lines.
- **Randomised timeouts are load-bearing.** With fixed timeouts, every node
  times out together and the cluster splits the vote over and over; the jitter
  is what lets one candidate get ahead.
- **Simulating a crash is more than stopping a process.** Blocking the leader's
  traffic *and* stopping its clock is what a real failure looks like; leaving
  the network open lets the "dead" node keep campaigning.
- **`-race` is the test that matters for concurrent code.** The state machine is
  touched from one goroutine per inbound message; the race detector proves the
  mutex discipline actually holds instead of hoping it does.

## Limits and next steps

- **No persistence.** A restart loses the log and the term. Real Raft writes
  term, vote and entries to disk before responding - that is what makes it
  crash-safe, and it is the first thing I would add.
- **No snapshots or log compaction**, so the log grows forever.
- **No cluster membership changes** (adding or removing nodes at runtime).
- **No pre-vote or check-quorum**, so a partitioned node can keep raising terms
  and disrupt the cluster when it rejoins.
- **The transport is in-memory and unordered**, which is a good model of a
  network that reorders and drops, but it is not a real one.
- Next steps: a WAL for term/vote/entries, snapshots, a `RequestVote` pre-vote
  phase, and a property test that runs hundreds of random partitions and checks
  the log-matching invariant.

## AI assistance

Built with an AI pair programmer (Instinct) writing code, tests and this README
alongside me. The design decisions, the debugging (the single-node election bug
above) and running the suite and demo were done in the same session. Treat it as
AI-assisted work, not purely hand-written code.
