"""Scenario tests on the deterministic simulator."""
import random
from sim import Cluster
from raft import LEADER

PASS, FAIL = [], []


def wait_for_leader(c, timeout=3000):
    end = c.now + timeout
    while c.now < end:
        c.step(c.now + 20)
        lid, node = c.leader()
        if lid is not None:
            return lid, node
    return None, None


def converge(c, expect=None, steps=4000, within=None):
    """Run until every live node has applied the same state (== expect)."""
    for _ in range(steps):
        c.step(c.now + 20)
        live = [n for nid, n in c.nodes.items()
                if nid not in c.dead and (within is None or nid in within)]
        states = [{k: v for k, v in n.state.items() if not k.startswith("__")} for n in live]
        if states and all(s == states[0] for s in states):
            if expect is None or states[0] == expect:
                return states[0]
    return None


def run(name, fn):
    try:
        fn()
        PASS.append(name)
        print(f"PASS {name}")
    except AssertionError as e:
        FAIL.append(name)
        print(f"FAIL {name}: {e}")


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


def scenario_election():
    for seed in range(5):
        c = Cluster(seed=seed, n=5)
        lid, node = wait_for_leader(c)
        check(lid is not None, f"seed {seed}: no leader elected")
    # single-node cluster elects itself
    c = Cluster(seed=9, n=1)
    lid, node = wait_for_leader(c)
    check(lid == 0, "single-node cluster did not elect")


def scenario_replication():
    for seed in range(5):
        c = Cluster(seed=seed, n=5)
        lid, node = wait_for_leader(c)
        check(lid is not None, "no leader")
        for i in range(50):
            ok, _ = c.propose(f"k{i}", i)
            check(ok, f"seed {seed} op {i}: leader rejected proposal")
        final = converge(c, expect={f"k{i}": i for i in range(50)})
        check(final is not None, f"seed {seed}: nodes did not converge")
        errs = c.check_safety({f"k{i}": i for i in range(50)})
        check(not errs, f"seed {seed}: {errs}")


def scenario_partition_majority():
    for seed in range(4):
        c = Cluster(seed=seed, n=5)
        lid, node = wait_for_leader(c)
        # split: 3 (incl. leader) vs 2, whichever side leader lands on
        a = [0, 1, 2]; b = [3, 4]
        if lid in b: a, b = b, a
        c.partition(set(a), set(b))
        c.step(c.now + 3000)
        lid2, n2 = c.leader()
        # the majority side must elect a leader and commit
        ok = any(n2.id == i for i in a) if lid2 is not None else False
        ok2, _ = c.propose("x", 1)
        check(ok and ok2, f"seed {seed}: majority side failed (leader={lid2})")
        # minority side must NOT elect a leader that commits
        minor = [n for i, n in c.nodes.items() if i in b]
        check(not any(n.role == LEADER for n in minor), f"seed {seed}: minority elected a leader")
        c.heal()
        st = converge(c, expect={"x": 1})
        check(st is not None and st.get("x") == 1, f"seed {seed}: no convergence after heal")
        check(not c.check_safety({"x": 1}), f"seed {seed}: safety violated")


def scenario_leader_crash():
    c = Cluster(seed=11, n=5)
    lid, node = wait_for_leader(c)
    c.propose("a", 1)
    c.step(c.now + 300)
    check(converge(c, expect={"a": 1}) is not None, "pre-crash commit missing")
    c.crash(lid)
    c.step(c.now + 2000)
    lid2, n2 = wait_for_leader(c)
    check(lid2 is not None and lid2 != lid, "no new leader after crash")
    ok, _ = c.propose("b", 2)
    check(ok, "new leader rejected writes")
    check(converge(c, expect={"a": 1, "b": 2}) is not None, "state wrong after leader change")
    check(not c.check_safety({"a": 1, "b": 2}), "safety violated")


def scenario_persistence():
    for seed in range(3):
        c = Cluster(seed=seed, n=5)
        lid, _ = wait_for_leader(c)
        for i in range(30):
            c.propose(f"k{i}", i)
        c.step(c.now + 1500)
        # crash half the cluster hard, then restart them one by one
        dead = [lid] if seed % 2 else [0, 1]
        for d in dead: c.crash(d)
        c.step(c.now + 1500)
        lid2, _ = wait_for_leader(c)
        check(lid2 is not None, f"seed {seed}: no leader with half down")
        for d in dead: c.restart(d)
        st = converge(c)
        check(st == {f"k{i}": i for i in range(30)},
              f"seed {seed}: restarted nodes lost committed data: {st}")


def scenario_snapshots():
    c = Cluster(seed=21, n=3, heartbeat=40)
    lid, node = wait_for_leader(c)
    # node 2 dies before any replication: it must later catch up from a snapshot
    c.crash(2)
    for i in range(120):
        c.propose("k", i)  # one hot key keeps the state small
    c.step(c.now + 2500)
    lid, node = c.leader()
    check(node is not None, "no leader with node 2 down")
    check(node.compact(100), "leader refused to snapshot")
    check(node.store.snap_index == 100, "snapshot compaction wrong")
    check(node.store.log == [e for e in node.store.log
                             if 100 < node.store.snap_index + 1 + node.store.log.index(e) <= node.store.last_log_index()],
          "compaction left the wrong log tail")
    for i in range(20):
        c.propose("k", 1000 + i)
    c.step(c.now + 1500)
    c.restart(2)
    c.step(c.now + 4000)
    st = converge(c)
    check(st is not None and st["k"] == 1019, f"snapshot catch-up failed: {st}")
    for n in c.nodes.values():
        check(n.state.get("k") == 1019, f"node {n.id} wrong state after snapshot catchup: {n.state.get('k')}")


def scenario_membership():
    def drive_config(c, cmd, target, timeout=8000):
        """Propose a config change until it is committed (leader may step
        down mid-flight; the uncommitted entry is legitimately lost)."""
        end = c.now + timeout
        while c.now < end:
            lid, node = c.leader()
            if lid is not None:
                node.propose(cmd)
            c.step(c.now + 200)
            if lid is not None and c.nodes[lid].store.config == target:
                return True
        return False

    c = Cluster(seed=31, n=3)
    wait_for_leader(c)
    # single-server changes: add two nodes, then remove one
    c.add_node(3, [0, 1, 2])
    check(drive_config(c, ("add", 3), [0, 1, 2, 3]), "add 3 never committed")
    c.add_node(4, [0, 1, 2, 3])
    check(drive_config(c, ("add", 4), [0, 1, 2, 3, 4]), "add 4 never committed")
    check(drive_config(c, ("remove", 0), [1, 2, 3, 4]), "remove 0 never committed")
    c.step(c.now + 1500)
    for nid, n in c.nodes.items():
        if nid == 0: continue
        check(n.store.config == [1, 2, 3, 4], f"node {nid} config wrong: {n.store.config}")
    ok, _ = c.propose("post", 1)
    check(ok, "post-change write rejected")
    st = converge(c, expect={"post": 1}, within={1, 2, 3, 4})
    check(st is not None and st.get("post") == 1, f"writes failed after membership change: {st}")


def scenario_chaos():
    """Random drops, crashes, restarts and partitions; cluster must converge
    and committed history must survive every round."""
    for seed in range(6):
        rng = random.Random(seed)
        c = Cluster(seed=seed, n=5, drop=0.02, delay=(1, 8))
        lid, _ = wait_for_leader(c)
        expect = {}
        for round_no in range(8):
            # burst of writes
            for i in range(10):
                k, v = f"r{round_no}k{i}", i
                c.propose(k, v)
            c.step(c.now + 400)
            # an applied entry is committed by definition; record what we saw
            for n in c.nodes.values():
                if n.id not in c.dead:
                    for k, v in n.state.items():
                        if not k.startswith("__"):
                            expect[k] = v
            action = rng.random()
            if action < 0.4:
                live = [i for i in range(5) if i not in c.dead]
                if live: c.crash(rng.choice(live))
            elif action < 0.6:
                if c.dead: c.restart(rng.choice(sorted(c.dead)))
            elif action < 0.75:
                a = [i for i in range(5) if i % 2 == 0]; b = [i for i in range(5) if i % 2 == 1]
                c.partition(set(a), set(b))
            else:
                c.heal()
            c.step(c.now + 600)
        c.heal()
        for d in sorted(c.dead): c.restart(d)
        c.step(c.now + 6000)
        st = converge(c)
        check(st is not None, f"seed {seed}: never converged; trace tail: {c.trace[-6:]}")
        # every committed write must be visible (committed entries are never lost)
        lost = [k for k in expect if st.get(k) != expect[k]]
        check(not lost, f"seed {seed}: lost committed writes {lost}")
        errs = c.check_safety(expect)
        check(not errs, f"seed {seed}: safety {errs}")
        ow = [n.unsafe_overwrites for n in c.nodes.values()]
        check(not any(ow), f"seed {seed}: {sum(ow)} writes over the committed region")
        # at most one leader per term
        terms = {}
        for term, lead in c.leader_history:
            check(term not in terms or terms[term] == lead,
                  f"seed {seed}: two leaders in term {term}")
            terms[term] = lead


if __name__ == "__main__":
    run("election", scenario_election)
    run("replication", scenario_replication)
    run("partition majority/minority", scenario_partition_majority)
    run("leader crash + failover", scenario_leader_crash)
    run("persistence across crash/restart", scenario_persistence)
    run("snapshotting + slow node catch-up", scenario_snapshots)
    run("membership changes", scenario_membership)
    run("chaos (drops, crashes, partitions)", scenario_chaos)
    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
