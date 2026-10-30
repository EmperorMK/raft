"""Raft consensus, from scratch. Deterministic node logic; no threads, no sockets:
the node is a pure state machine fed RPCs and ticks by a simulator."""
import random
import os

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


class Entry:
    __slots__ = ("term", "cmd")
    def __init__(self, term, cmd=None):
        self.term = term          # term the entry was created in
        self.cmd = cmd            # None => config change entry


class PersistentState:
    """What Raft requires on stable storage before responding to any RPC.
    The simulator holds one of these per node; a crash wipes volatile state
    and keeps this (disk failure would drop it)."""
    def __init__(self, node_id):
        self.node_id = node_id
        self.current_term = 0
        self.voted_for = None
        self.log = []                      # log[0] is the sentinel
        # snapshot: entries below snap_index are compacted away
        self.snap_index = 0                # index of last entry included in snapshot
        self.snap_term = 0
        self.snap_state = {}               # state machine snapshot
        self.config = [node_id]            # current cluster config (peer ids)

    # --- log helpers, offset by snapshot compaction -------------------------
    def last_log_index(self):
        return self.snap_index + len(self.log)

    def term_at(self, index):
        if index == self.snap_index:
            return self.snap_term
        if index < self.snap_index or index > self.snap_index + len(self.log):
            return 0
        return self.log[index - self.snap_index - 1].term

    def entry_at(self, index):
        if index <= self.snap_index or index > self.snap_index + len(self.log):
            return None
        return self.log[index - self.snap_index - 1]

    def append_from(self, index, entries):
        """Replace log from index+1 onward with entries (Raft 5.3 semantics)."""
        if not entries:
            return
        pos = index - self.snap_index - 1  # log-list position of entry `index`
        self.log = self.log[:max(pos + 1, 0)] + entries

    def truncate_conflicts(self, prev_index, entries):
        """Return entries that don't conflict with what we already have."""
        keep = []
        for i, e in enumerate(entries):
            idx = prev_index + 1 + i
            existing = self.term_at(idx)
            if existing != 0 and existing == e.term:
                continue
            keep = entries[i:]
            break
        else:
            keep = []
        return keep

    def to_snapshot(self, index, state):
        """Compact the log through `index`."""
        assert index >= self.snap_index and index >= self.commit_index
        self.snap_term = self.term_at(index)
        self.snap_index = index
        self.log = self.log[index - self.snap_index:]  # set below (careful: snap_index changed)
    # NOTE: to_snapshot is implemented properly in Node.compact(); this stub is unused.


class Node:
    def __init__(self, node_id, peers, rng, election_base=150, election_jitter=150,
                 heartbeat=40, storage=None):
        self.id = node_id
        self.peers = list(peers)           # full membership (initial config)
        self.rng = rng
        self.election_base = election_base
        self.election_jitter = election_jitter
        self.heartbeat = heartbeat

        # persistent
        self.store = storage if storage is not None else PersistentState(node_id)
        self.store.config = list(peers)
        # volatile
        self.role = FOLLOWER
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id = None
        self.votes = set()
        self.next_index = {}
        self.match_index = {}
        self.election_deadline = 0
        self.now = 0
        self.state = {}                    # applied state machine (kv)
        self.snap_state = {}               # state machine as of snap_index
        # config-change machinery (single-server changes, Raft dissertation ch.6)
        self.adding = None                 # peer id being added, uncommitted
        self.removing = None
        self.rejected_by = set()           # nodes that rejected an uncommitted config change
        self.leader_since = None
        self.pending_config_entry = None   # (add/remove, peer) awaiting append

        self.outbox = []                   # (to, rpc, at) emitted this step
        self.events = []                   # human-readable trace of decisions
        self.next_tick = None              # when the simulator should tick us next
        self.tick_gen = 0                  # stale tick events are dropped
        self.tick_dirty = False
        self.last_leader_contact = 0       # for the removed-server vote guard
        self.unsafe_overwrites = 0         # committed-region conflicts (must stay 0)

    # ---------- helpers -----------------------------------------------------
    @property
    def term(self):
        return self.store.current_term

    @property
    def log(self):
        return self.store.log

    def majority(self):
        return len(self.config_for_quorum()) // 2 + 1

    def config_for_quorum(self):
        """Quorum config: the config that must approve new writes."""
        return self.store.config

    def reset_election_timer(self):
        self.election_deadline = self.now + self.election_base + self.rng.randint(0, self.election_jitter)
        self.schedule_next_tick(self.now)

    def persist_config(self, config):
        self.store.config = list(config)

    # ---------- driving ------------------------------------------------------
    def schedule_next_tick(self, now):
        self.now = now
        nxt = self.election_deadline if self.role != LEADER else self.next_heartbeat
        self.next_tick = max(nxt, now + 1)
        self.tick_gen += 1
        self.tick_dirty = True

    def tick(self, now):
        self.now = now
        if self.role != LEADER and now >= self.election_deadline:
            self.start_election()
        elif self.role == LEADER:
            if now >= self.next_heartbeat:
                self.broadcast_heartbeat()
        self.schedule_next_tick(now)

    def start_election(self):
        if self.id not in self.config_for_quorum() and not self._in_any_config():
            return
        self.role = CANDIDATE
        self.store.current_term += 1
        self.voted_for = self.id
        self.store.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self.reset_election_timer()
        self.events.append(f"t{self.now}: candidate for term {self.store.current_term}")
        for p in self.config_for_quorum():
            if p == self.id:
                continue
            li, lt = self.store.last_log_index(), self.store.term_at(self.store.last_log_index())
            self.outbox.append((p, {"type": "RequestVote", "term": self.store.current_term,
                                    "candidate": self.id, "last_log_index": li, "last_log_term": lt}, self.now))
        if len(self.votes) >= self.majority():
            self.become_leader()

    def _in_any_config(self):
        return True  # learners handled implicitly; single-node config change keeps node in config

    def become_leader(self):
        self.role = LEADER
        self.leader_id = self.id
        # append a no-op in our own term: without it, entries from previous
        # terms can never be committed by counting (Raft 5.4.2)
        self.store.log.append(Entry(self.term, None))
        li = self.store.last_log_index()
        self.next_index = {p: li + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.match_index[self.id] = li
        self.next_heartbeat = self.now
        self.schedule_next_tick(self.now)
        self.leader_since = self.now
        self.rejected_by.clear()
        self.events.append(f"t{self.now}: leader for term {self.store.current_term}")
        self._maybe_commit()
        self.broadcast_heartbeat()

    def broadcast_heartbeat(self):
        self.next_heartbeat = self.now + self.heartbeat
        for p in self.peers:
            if p == self.id:
                continue
            ni = self.next_index.get(p, self.store.last_log_index() + 1)
            if ni <= self.store.snap_index:
                self.send_snapshot(p)
            else:
                prev, prev_term = ni - 1, self.store.term_at(ni - 1)
                ents = self.store.log[ni - self.store.snap_index - 1:][:8]
                self.outbox.append((p, {"type": "AppendEntries", "term": self.term,
                                        "leader": self.id, "prev_index": prev, "prev_term": prev_term,
                                        "entries": [(e.term, e.cmd) for e in ents],
                                        "commit": self.commit_index}, self.now))

    def send_snapshot(self, p):
        self.outbox.append((p, {"type": "InstallSnapshot", "term": self.term, "leader": self.id,
                                "snap_index": self.store.snap_index, "snap_term": self.store.snap_term,
                                "state": dict(self.snap_state)}, self.now))

    # ---------- RPC handling -------------------------------------------------
    def handle(self, now, rpc):
        self.now = now
        t = rpc["type"]
        if t == "RequestVote":
            return self.on_request_vote(rpc)
        if t == "AppendEntries":
            return self.on_append_entries(rpc)
        if t == "InstallSnapshot":
            return self.on_install_snapshot(rpc)
        if t == "RequestVoteReply":
            return self.on_vote_reply(rpc)
        if t == "AppendEntriesReply":
            self.on_append_reply(now, rpc["from"], rpc)
            return None
        raise ValueError(t)

    def maybe_step_down(self, term):
        """Any RPC or reply with a higher term forces us to follower."""
        if term > self.term:
            self.peers = list(self.store.config)  # drop speculative membership
            self.store.current_term = term
            self.store.voted_for = None
            self.voted_for = None
            if self.role != FOLLOWER:
                self.role = FOLLOWER
                self.leader_id = None
            self.reset_election_timer()
            return True
        return False

    def on_request_vote(self, rpc):
        self.maybe_step_down(rpc["term"])
        grant = False
        if rpc["term"] == self.term and (self.voted_for in (None, rpc["candidate"])):
            up = (rpc["last_log_term"], rpc["last_log_index"]) >= \
                 (self.store.term_at(self.store.last_log_index()), self.store.last_log_index())
            grant = up and (self.leader_id is None or
                            self.now - self.last_leader_contact >= self.election_base)
            if grant:
                self.voted_for = rpc["candidate"]
                self.store.voted_for = rpc["candidate"]
                self.reset_election_timer()
        return {"type": "RequestVoteReply", "term": self.term, "granted": grant, "from": self.id}

    def on_vote_reply(self, rpc):
        self.maybe_step_down(rpc["term"])
        if self.role == CANDIDATE and rpc["term"] == self.term and rpc["granted"]:
            self.votes.add(rpc["from"])
            if len(self.votes) >= self.majority():
                self.become_leader()
        return None

    def on_append_entries(self, rpc):
        self.maybe_step_down(rpc["term"])
        if rpc["term"] < self.term or self.role == LEADER:
            return {"type": "AppendEntriesReply", "term": self.term, "success": False, "match": 0, "from": self.id}
        self.role = FOLLOWER
        self.leader_id = rpc["leader"]
        self.last_leader_contact = self.now
        self.reset_election_timer()
        pi, pt = rpc["prev_index"], rpc["prev_term"]
        if pi > self.store.last_log_index() or self.store.term_at(pi) != pt:
            # tell the leader to back up; binary-search style hint
            hint = min(pi, self.store.last_log_index())
            if pi <= self.store.last_log_index() and self.store.term_at(pi) != pt:
                # conflict: skip the whole run of entries with this term
                while hint > self.store.snap_index + 1 and self.store.term_at(hint - 1) == self.store.term_at(hint):
                    hint -= 1
            return {"type": "AppendEntriesReply", "term": self.term, "success": False, "match": hint - 1 if pi <= self.store.last_log_index() else 0, "from": self.id}
        entries = [Entry(t, c) for t, c in rpc["entries"]]
        for i, e in enumerate(entries):
            idx = pi + 1 + i
            existing = self.store.term_at(idx)
            if existing == e.term:
                continue  # identical prefix, keep it
            if idx <= self.commit_index:
                self.unsafe_overwrites += 1  # correctness alarm for the tests
            if existing != 0 or idx <= self.store.last_log_index():
                self.store.log = self.store.log[:idx - self.store.snap_index - 1]
            self.store.log.extend(entries[i:])
            break
        # Raft 5.3: a follower commits only up to the last entry this
        # message actually carried; anything past it is unverified.
        new_commit = min(rpc["commit"], pi + len(rpc["entries"]))
        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self.apply_committed()
        return {"type": "AppendEntriesReply", "term": self.term, "success": True,
                "match": pi + len(rpc["entries"]), "from": self.id}

    def on_install_snapshot(self, rpc):
        self.maybe_step_down(rpc["term"])
        if rpc["term"] < self.term:
            return {"type": "AppendEntriesReply", "term": self.term, "success": False, "match": 0, "from": self.id}
        self.role = FOLLOWER
        self.leader_id = rpc["leader"]
        self.reset_election_timer()
        si, st = rpc["snap_index"], rpc["snap_term"]
        if si <= self.store.snap_index or (si <= self.commit_index and si > 0):
            # stale snapshot, ignore
            return {"type": "AppendEntriesReply", "term": self.term, "success": True, "match": self.store.last_log_index(), "from": self.id}
        self.store.snap_index, self.store.snap_term = si, st
        self.store.log = []
        self.snap_state = dict(rpc["state"])
        self.commit_index = max(self.commit_index, si)
        self.last_applied = si
        self.state = dict(rpc["state"])
        self.persist_config(self._config_in_snapshot(rpc))
        return {"type": "AppendEntriesReply", "term": self.term, "success": True, "match": si, "from": self.id}

    def _config_in_snapshot(self, rpc):
        # config is carried in the snapshot state under key __config__
        cfg = rpc["state"].get("__config__")
        return cfg if cfg else self.store.config

    # ---------- applying ------------------------------------------------------
    def apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            e = self.store.entry_at(self.last_applied)
            if e is None:
                break  # applied from snapshot region (shouldn't happen; guarded)
            if e.cmd is not None and isinstance(e.cmd, tuple) and e.cmd[0] in ("add", "remove"):
                self._apply_config(e.cmd)
            elif e.cmd is not None:
                k, v = e.cmd
                if v is None:
                    self.state.pop(k, None)
                else:
                    self.state[k] = v

    def _apply_config(self, cmd):
        op, peer = cmd
        cfg = list(self.store.config)
        if op == "add" and peer not in cfg:
            cfg.append(peer)
        if op == "remove" and peer in cfg:
            cfg.remove(peer)
        self.store.config = cfg
        self.adding = self.removing = None
        if self.role == LEADER and op == "remove" and peer == self.id:
            self.role = FOLLOWER
            self.leader_id = None
            self.peers = cfg
            self.reset_election_timer()

    # ---------- leader-side commit advance ------------------------------------
    def on_append_reply(self, now, peer, reply):
        self.now = now
        if self.maybe_step_down(reply["term"]) or self.role != LEADER:
            return
        if reply["success"]:
            self.match_index[peer] = max(self.match_index.get(peer, 0), reply["match"])
            self.next_index[peer] = max(reply["match"] + 1, 1)
            self._maybe_commit()
            self._check_config_rejected(peer)
        else:
            self.next_index[peer] = max(min(self.next_index.get(peer, 1), reply.get("match", 0) + 1), 1)

    def _maybe_commit(self):
        """Commit index can advance only over a majority of the current
        config; a config entry also needs a majority of the new config
        (dissertation: stored on a majority of servers, using new config)."""
        cfg = self.config_for_quorum()
        reps = [self.match_index.get(p, 0) for p in cfg if p != self.id]
        own = self.store.last_log_index()
        # candidate commit points, highest first
        for cand in sorted(set(reps + [own]), reverse=True):
            if cand <= self.commit_index:
                continue
            if self.store.term_at(cand) != self.term:
                continue  # never commit a previous term's entry by counting
            ok = sum(1 for m in reps if m >= cand) + (1 if cand <= own else 0)
            if ok >= len(cfg) // 2 + 1:
                # config-entry rule: if the entry at cand is a config change,
                # require majority of the NEW config too
                e = self.store.entry_at(cand)
                if e is not None and e.cmd and isinstance(e.cmd, tuple) and e.cmd[0] in ("add", "remove"):
                    newcfg = list(cfg) + ([e.cmd[1]] if e.cmd[0] == "add" and e.cmd[1] not in cfg else [])
                    if e.cmd[0] == "remove" and e.cmd[1] in cfg:
                        newcfg = [p for p in cfg if p != e.cmd[1]]
                    need = len(newcfg) // 2 + 1
                    have = sum(1 for p in newcfg if self.match_index.get(p, own if p == self.id else 0) >= cand)
                    if have < need:
                        continue
                self.commit_index = cand
                self.apply_committed()
                break

    def _check_config_rejected(self, peer):
        if self.adding and peer in self.rejected_by:
            return
        # nodes that can't take the new config flag it; dissertation 6.2 vote check
        # implemented via AppendEntries rejection is simplified here.

    # ---------- client-facing -------------------------------------------------
    def propose(self, cmd):
        if self.role != LEADER:
            return False
        e = Entry(self.term, cmd)
        self.store.log.append(e)
        self.match_index[self.id] = self.store.last_log_index()
        self.next_index[self.id] = self.store.last_log_index() + 1
        if isinstance(cmd, tuple) and cmd[0] == "add" and cmd[1] not in self.peers:
            self.peers.append(cmd[1])  # start replicating to the joiner now
        self._maybe_commit()  # single-node config fast path
        return True

    def compact(self, through_index):
        """Snapshot the state machine at through_index and drop older entries."""
        if through_index <= self.store.snap_index or through_index > self.commit_index:
            return False
        self.apply_committed()
        snap_state = dict(self.state)
        snap_state["__config__"] = list(self.store.config)
        self.store.snap_term = self.store.term_at(through_index)
        self.store.log = self.store.log[through_index - self.store.snap_index:]
        self.store.snap_index = through_index
        self.snap_state = snap_state
        return True
