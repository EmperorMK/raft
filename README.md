# raft

Raft consensus, implemented from scratch in Python. No frameworks, no dependencies: 878 lines across three files, plus a deterministic failure-injection simulator and a safety checker that verifies consistency after every run.

## Design

**`raft.py` — the node.** A pure state machine: no threads, no sockets. The node receives RPCs and ticks from the simulator and answers them, which makes every run reproducible. It implements:

- leader elections (split votes, vote splitting by log freshness)
- log replication with conflict repair (Raft 5.3 semantics: a follower's divergent tail is replaced with the leader's log on conflict)
- persistent state (`current_term`, `voted_for`, `log`) held on "stable storage" the simulator wipes on crash
- snapshotting (log compaction with `snap_index`/`snap_term`, snapshot install for nodes that fell behind)
- single-server membership changes (config carried as log entries)

**`sim.py` — the simulator.** A discrete-event cluster with one seeded RNG driving everything: message drops, delivery delays, restart jitter, crash injection, and network partitions. Same seed, identical run, so a failure always reproduces.

**`tests.py` — the scenarios.** Eight deterministic scenarios plus a chaos loop.

## Scenarios

1. election
2. replication
3. partition majority/minority
4. leader crash + failover
5. persistence across crash/restart
6. snapshotting + slow node catch-up
7. membership changes (add/remove single servers)
8. chaos: random drops, crashes, and partitions across many seeds

## What the chaos test verifies

- every live node converges to the same applied state
- committed writes are never lost
- at most one leader per term, across the whole run
- no write ever lands over the committed log region

## Running

```
python3 tests.py
```

All eight scenarios pass across the chaos seeds (last verified run: 8 passed, 0 failed).

## Bugs the tests caught

The suite earned its keep during development. Two of the failures it pinned down:

- **Quorum violation via shrunk logs.** A term-7 leader won an election on the majority side with a log ending at entry 21 while committed entries lived up to 41 on another node; voters' logs had already shrunk below their committed prefix before that election. Fixed by correcting the vote-grant rule to enforce the log-freshness check against the voter's *actual* committed state.
- **Committing past what a message carried.** A follower applied `commit_index` past the entries an AppendEntries actually contained, committing 20 divergent entries the leader never verified. Fixed with the paper's rule: a leader only implicitly commits entries from its own term, counted through the follower's match of that message.

## License

None yet. Ask before reusing.
