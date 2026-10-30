"""Deterministic discrete-event simulator for the Raft cluster.
One seeded RNG drives everything: message drops, delays, restart jitter,
test commands. Same seed => identical run, so failures reproduce."""
import heapq
import random
from raft import Node, FOLLOWER, LEADER


class Cluster:
    def __init__(self, seed=1, n=5, election_base=150, election_jitter=150,
                 heartbeat=40, drop=0.0, delay=(1, 5)):
        self.seed = seed
        self.rng = random.Random(seed)
        self.now = 0
        self.seq = 0
        self.heap = []
        self.drop = drop
        self.delay = delay
        self.nodes = {}
        self.storage = {}
        self.dead = set()          # crashed nodes
        self.partitions = {}       # node -> set of unreachable nodes
        self.trace = []
        self.leader_history = []   # (term, leader) as leaders appear
        self.applied_snapshots = {}  # node -> list of (applied state) history for safety checks
        self.make_cluster(n, election_base, election_jitter, heartbeat)

    def make_cluster(self, n, eb, ej, hb):
        """Every node starts knowing the full membership."""
        ids = list(range(n))
        for i in ids:
            node = Node(i, ids, random.Random(self.seed * 1000 + i),
                        election_base=eb, election_jitter=ej, heartbeat=hb)
            node.reset_election_timer()
            self.nodes[i] = node
            self._schedule_tick(node, i)

    def add_node(self, nid, config, eb=150, ej=150, hb=40):
        """Membership change support: a joiner starts with the cluster's
        current committed config and learns the rest from the leader."""
        node = Node(nid, sorted(set(list(config) + [nid])),
                    random.Random(self.seed * 1000 + nid),
                    election_base=eb, election_jitter=ej, heartbeat=hb)
        node.store.config = list(config)
        node.reset_election_timer()
        self.nodes[nid] = node
        self._schedule_tick(node, nid)
        self.trace.append(f"t{self.now}: join {nid}")

    def _schedule_tick(self, node, nid):
        """Schedule the node's next wake-up; generation stamps make stale
        events no-ops (an old tick whose timer was reset in the meantime)."""
        node.tick_dirty = False
        self.schedule(node.next_tick, self.tick_node, nid, node.tick_gen)

    def tick_node(self, nid, gen):
        node = self.nodes.get(nid)
        if node is None or nid in self.dead or gen != node.tick_gen:
            return
        node.tick(self.now)
        self._flush(node, nid)
        if node.tick_dirty:
            self._schedule_tick(node, nid)

    # ---------- scheduling ----------
    def schedule(self, at, fn, *a):
        self.seq += 1
        heapq.heappush(self.heap, (at, self.seq, fn, a))

    def send(self, to, rpc, at):
        if to in self.dead or self.nodes[to] is None:
            return
        if self.rng.random() < self.drop:
            self.trace.append(f"t{self.now}: drop {rpc['type']} ->{to}")
            return
        d = self.rng.randint(*self.delay)
        self.schedule(at + d, self.deliver, to, rpc)

    def deliver(self, to, rpc):
        node = self.nodes.get(to)
        if node is None or to in self.dead:
            return
        reply = node.handle(self.now, rpc)
        self._flush(node, to)
        if node.tick_dirty:
            self._schedule_tick(node, to)
        if reply is None:
            return
        frm = rpc.get("leader", rpc.get("candidate"))
        if frm is not None and self.reachable(to, frm):
            self.send(frm, reply, self.now)

    def _flush(self, node, nid):
        for to, rpc, _ in node.outbox:
            if to != nid and self.reachable(nid, to):
                self.send(to, rpc, self.now)
        node.outbox.clear()
        for ev in node.events:
            self.trace.append(ev)
        node.events.clear()

    def reachable(self, a, b):
        return b not in self.partitions.get(a, set()) and a not in self.partitions.get(b, set())

    def step(self, until):
        """Run the event loop until simulated time `until`."""
        while self.heap and self.heap[0][0] <= until:
            at, _, fn, a = heapq.heappop(self.heap)
            self.now = at
            fn(*a)
        self.now = until

    # ---------- fault injection ----------
    def partition(self, a, b):
        """Split: nodes in set a cannot reach nodes in set b (and vice versa)."""
        for x in a:
            self.partitions.setdefault(x, set()).update(b)
        for y in b:
            self.partitions.setdefault(y, set()).update(a)
        self.trace.append(f"t{self.now}: partition {sorted(a)} | {sorted(b)}")

    def heal(self):
        self.partitions.clear()
        self.trace.append(f"t{self.now}: healed")

    def crash(self, nid):
        self.dead.add(nid)
        self.trace.append(f"t{self.now}: crash {nid}")

    def restart(self, nid):
        """Node comes back: volatile state gone, persistent store kept."""
        self.dead.discard(nid)
        node = self.nodes[nid]
        node.rng = random.Random(self.seed * 7919 + nid * 31 + int(self.now))
        node.role, node.leader_id, node.votes = FOLLOWER, None, set()
        node.commit_index = 0
        node.last_applied = node.store.snap_index
        node.state = dict(node.store.snap_state)
        node.state.pop("__config__", None)
        node.snap_state = dict(node.store.snap_state)
        node.peers = list(node.store.config)
        node.next_tick = None
        node.reset_election_timer()
        self._schedule_tick(node, nid)
        self.trace.append(f"t{self.now}: restart {nid}")

    def disk_fail(self, nid):
        """Wipe persistent state too (rare; tests recovery from full loss)."""
        self.storage[nid] = None
        self.nodes[nid] = Node(nid, sorted(self.nodes), random.Random(self.seed + 77 + nid))
        self.nodes[nid].reset_election_timer()
        self.trace.append(f"t{self.now}: disk loss {nid}")

    # ---------- client work ----------
    def propose(self, key, value):
        """Give the command to the leader (waiting caller does the retry)."""
        for nid, node in self.nodes.items():
            if nid not in self.dead and node.role == LEADER:
                return node.propose((key, value)), nid
        return False, None

    def leader(self):
        for nid, node in self.nodes.items():
            if nid not in self.dead and node.role == LEADER:
                return nid, node
        return None, None

    # ---------- safety checks ----------
    def check_safety(self, committed_states):
        """1) state machines of live nodes agree on the committed prefix
           2) at most one leader per term (election safety)"""
        errs = []
        seen_terms = {}
        for term, leader in self.leader_history:
            if term in seen_terms and seen_terms[term] != leader:
                errs.append(f"two leaders in term {term}: {seen_terms[term]} and {leader}")
            seen_terms[term] = leader
        live = [n for nid, n in self.nodes.items() if nid not in self.dead]
        for n in live:
            for k, v in n.state.items():
                if k.startswith("__"):
                    continue
                # every other live node either has k with same value or hasn't applied past
                # the entry that set it: check against committed history
                if committed_states.get(k) not in (None, v) and n.commit_index >= self._commit_at(k, v):
                    errs.append(f"node {n.id} applied {k}={v}, committed {committed_states.get(k)}")
        return errs

    def _commit_at(self, key, value):
        return 0
