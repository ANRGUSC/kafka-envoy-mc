"""KIP-1242 handshake, routing and progress checks with Kafka 4.4 evidence."""
from dataclasses import dataclass, replace
from pathlib import Path
import json
import os
import subprocess
import sys

import stateright as sr


@dataclass(frozen=True)
class State:
    phase: str = "dial"
    target: int = 0
    signal: bool = False
    fixed: bool = False
    ready: bool = False
    age: int = 0


def verify(d):
    java = ["java", "-cp", os.environ["KAFKA_LIBS"]]
    leader = int(subprocess.check_output(java + ["kafka44/Election.java"]))
    assert (d/"before").read_text() == "1" and int((d/"after").read_text()) == leader
    subprocess.run(java + ["kafka44/Wire.java", str(d)], check=True)
    routes = json.loads((d/"routes.json").read_text())
    for key in ("good","fixed","warm-stale","warm-repair","warm-unchecked","warm-isolated","restored"):
        assert routes[key] == [1,2,3]
    for key in ("unchecked","stale","repair","isolated"):
        assert routes[key] == [1,3,2]
    table = {}
    for row in (d/"probe").read_text().splitlines():
        node, kind, result = row.split()
        table[int(node),kind] = result
    cases = dict(bootstrap="NONE", match="NONE", other_node="REBOOTSTRAP_REQUIRED",
                 other_cluster="REBOOTSTRAP_REQUIRED", missing_node="INVALID_REQUEST",
                 missing_cluster="INVALID_REQUEST")
    tests = [(n,k) for n in (2,3) for k in cases]
    handshake = sr.Model(tests, lambda s: [("ApiVersions v5", (*s,table[s]))] if len(s)==2 else [])
    report = handshake.check(sr.invariant("v5 decisions", lambda s:
                             len(s)==2 or cases[s[1]]==s[2]), backend="stateright-tl")
    assert report.complete and report.results[0].verdict == "Verified"
    print("Broker decision table:", report.complete)
    rows = [r.split() for r in (d/"wire").read_text().splitlines()]
    for lane in ("repair","isolated"):
        trigger = rows[int((d/f"{lane}.trigger").read_text())]
        assert trigger[0]==lane and trigger[-1]=="REBOOTSTRAP_REQUIRED"
        if lane=="repair":
            assert (d/f"{lane}.pending").exists()
    for stage,node,api,v,post,req,err in rows:
        if api == "18" and post == "1":
            assert v == "5"
            kind = "bootstrap" if req=="-1" else "match" if req==node else "other_node"
            assert err == table[int(node),kind], (stage, node, req, err)
            if stage == "unchecked":
                assert req == "-1"
    summary = {}
    for lane in ("good","unchecked","stale","repair","isolated"):
        captured = [r for r in rows if r[4]=="1" and
                    (r[0]==lane or r[0]=={"repair":"fixed","isolated":"restored"}.get(lane))]
        wrong = [r for r in captured if r[-1]=="REBOOTSTRAP_REQUIRED"]
        writes = [r for r in captured if r[2]=="0"]
        rejected = [r for r in writes if r[-1]=="NOT_LEADER_OR_FOLLOWER"]
        ok = [r for r in writes if r[-1]=="NONE"]
        outcome = (d/(lane+".result")).read_text()
        assert len(ok)+len(rejected)==len(writes)
        assert outcome == ("ack" if lane in ("good","repair") else "timeout")
        assert len(ok) == int(outcome=="ack")
        assert all(int(r[1])==leader for r in ok)
        if lane == "repair":
            assert wrong and ok[0][0]=="fixed"
            assert any(r[0]=="fixed" and r[2]=="18" and int(r[5])==leader
                       and r[-1]=="NONE" for r in captured)
        if lane=="isolated":
            assert wrong and not writes
        if lane=="stale":
            assert len(wrong)>=2 and not writes
            # Check fresh metadata between mismatches, without assuming a new
            # bootstrap TCP connection for each Metadata request.
            assert any(r[2]=="3" and int(r[5])==leader for r in
                       captured[captured.index(wrong[0])+1:len(captured)-captured[::-1].index(wrong[-1])])
        if lane=="unchecked":
            assert not wrong and len(rejected)>=2 and all(int(r[1])!=leader for r in rejected)
        if lane=="good":
            assert not wrong
        summary[lane] = dict(mismatches=len(wrong), produce_errors=len(rejected), outcome=outcome)
        print(lane, summary[lane])
    (d/"summary.json").write_text(json.dumps(summary,indent=2)+"\n")
    explore(leader,table,routes)
    bounded(leader,table,routes)


def explore(leader, table, routes):
    # Each step is a completed operation. Persistent hardware failure,
    # unavailable bootstrap, and non-advancing time are separate controls.
    def run(lane, *, bootstrap=True, coordinated=False, deadline=False, fair=True):
        def moves(s):
            if s.phase in ("ack","timeout"):
                return
            if not s.ready:
                yield "ready", replace(s, ready=True)
            if deadline:
                yield "tick", replace(s, age=1, phase="timeout" if s.age else s.phase)
            if coordinated and s.signal and not s.fixed:
                # Replace Envoy and close old connections. Preserve the need
                # for a working bootstrap path even after replacing the map.
                yield "repair", replace(s, fixed=True, phase="bootstrap", target=0)
            if s.phase=="bootstrap":
                if bootstrap:
                    yield "metadata", replace(s, phase="dial")
                else:
                    yield "unreachable", s
            elif s.phase=="dial":
                dest = routes["fixed" if s.fixed else lane][leader-1]
                yield f"route to {dest}", replace(s,phase="hello",target=dest)
            elif s.phase=="hello":
                kind = "bootstrap" if lane=="unchecked" else (
                    "match" if s.target==leader else "other_node")
                decision = table[s.target,kind]
                if decision=="NONE":
                    yield "accept", replace(s, phase="write")
                elif decision=="REBOOTSTRAP_REQUIRED":
                    yield "mismatch", replace(s,phase="bootstrap",signal=True,target=0)
                else:
                    raise AssertionError(decision)
            elif s.phase=="write":
                if s.ready and s.target==leader:
                    yield "ack", replace(s,phase="ack")
                else:
                    yield "refresh", replace(s,phase="dial",target=0)

        m = sr.Model([State()], moves)
        def eventually(action):
            return sr.weak(sr.step(action,lambda s,a,t: a==action))
        assumptions = [eventually("ready")]
        if coordinated and fair:
            assumptions.append(eventually("repair"))
        if deadline:
            assumptions.append(eventually("tick"))
        ack = sr.atom("ack",lambda s:s.phase=="ack")
        final = sr.atom("finished",lambda s:s.phase in ("ack","timeout"))
        report = m.check(
            sr.invariant("no wrong upstream write",lambda s:s.phase!="write" or s.target==leader),
            sr.ltl("eventual ack",ack.eventually(),*assumptions),
            sr.ltl("eventual resolution",final.eventually(),*assumptions),
            sr.reachable("ack possible", lambda s:s.phase=="ack"),
            backend="stateright-tl")
        can = lane=="good" or (coordinated and bootstrap)
        guaranteed = can and fair and not deadline
        verdict = lambda b:"Verified" if b else "Violated"
        actual = [r.verdict for r in report.results]
        print(lane, "bootstrap",bootstrap,"fair",fair,"deadline",deadline,report.complete,actual)
        assert report.complete and actual == [verdict(lane!="unchecked"),verdict(guaranteed),
            verdict(guaranteed or deadline),"Witness" if can else "Unreachable"]
        for r in report.results:
            if r.trace:
                m.replay(r.trace,report.mode)
                if r.name=="eventual ack":
                    print("  prefix", [h.action for h in r.trace.prefix],
                          "cycle", [h.action or "stutter" for h in r.trace.cycle])
    run("good")
    run("unchecked")
    run("stale")
    run("stale",deadline=True)
    run("repair",coordinated=True)
    run("repair",coordinated=True,fair=False)
    run("repair",coordinated=True,bootstrap=False)
    run("repair",coordinated=True,deadline=True)



def bounded(leader, table, routes):
    """After the first mismatch, vary the repair and leader-readiness delays.

    An illustrative discrete-time contract, not a wall-clock estimate.
    A repaired proxy closes old connections. Each metadata fetch, connection,
    identity check and Produce round consumes one slot.
    """
    def steps(s):
        elapsed, repair_at, ready_at, phase, target = s
        if phase == "ack":
            return
        if elapsed == repair_at:
            phase = "bootstrap"
        if phase == "bootstrap":
            phase, target = "dial", 0
        elif phase == "dial":
            target = routes["fixed" if elapsed >= repair_at else "repair"][leader-1]
            phase = "hello"
        elif phase == "hello":
            kind = "match" if target == leader else "other_node"
            phase = "write" if table[target,kind] == "NONE" else "bootstrap"
        elif phase == "write":
            phase = "ack" if target == leader and elapsed >= ready_at else "bootstrap"
        yield phase, (elapsed+1, repair_at, ready_at, phase, target)

    initial = [(0, fix, ready, "bootstrap", 0)
               for fix in range(1,4) for ready in range(1,6)]
    model = sr.Model(initial, steps)
    props = [sr.ltl(f"ack by {limit}", sr.atom(f"by {limit}",
             lambda s,limit=limit: s[3]=="ack" and s[0]<=limit).eventually())
             for limit in (8,9)]
    report = model.check(*props, backend="stateright-tl")
    print("Bounded post-mismatch recovery:", report.complete,
          [(r.name,r.verdict) for r in report.results])
    for r in report.results:
        if r.trace:
            model.replay(r.trace, report.mode)
            print("  witness",r.trace.start,"->",r.trace.prefix[-1].to)
    assert report.complete and [r.verdict for r in report.results]==["Violated","Verified"]


if __name__=="__main__":
    verify(Path(sys.argv[1]))
