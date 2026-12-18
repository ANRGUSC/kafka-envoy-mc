"""Replay a live failover and explore schedules over measured decisions."""
from dataclasses import dataclass, replace
import json
import os
from pathlib import Path
import subprocess
import sys

import stateright as sr


@dataclass(frozen=True)
class State:
    phase: str = "elect"
    age: int = 0
    endpoint: int = 0
    target: int = 0
    misses: int = 0
    fixed: bool = False
    ready: bool = False


def check(d):
    java = ["java", "-cp", os.environ["KAFKA_LIBS"]]
    leader = int(subprocess.check_output(java + ["Election.java"]))
    assert int((d/"before").read_text()) == 1
    assert leader == int((d/"after").read_text()) != 1
    subprocess.run(java + ["Decisions.java", str(d)], check=True)
    samples = [s.split() for s in (d/"expiry").read_text().splitlines()]
    assert [int(t) for t, _, _ in samples] == [0,11999,12000]
    expiry = [e == "true" for _,e,_ in samples]
    retry = [r == "true" for _,_,r in samples]
    assert retry == [True, True, False]
    assert expiry == [False, False, True]
    routes = json.loads((d/"routes.json").read_text())
    assert routes == {"good":[1,2,3], "repair":[1,3,2], "stale":[1,3,2], "fixed":[1,2,3]}
    print("Kafka elected", leader, "Envoy upstreams", routes)
    # Decode the cached leader and error classes separately from client outcomes.
    observed = {lane: [] for lane in ("good", "stale", "repair")}
    cache, answers, refreshes = {}, {}, dict.fromkeys(observed, 0)
    for line in (d/"decoded").read_text().splitlines():
        stage, node, api, ver, post, cached, port, decision = line.split()
        lane = "repair" if stage == "fixed" else stage
        if post == "0":
            continue
        if api == "3":
            if int(cached) == leader:
                assert int(port) == {"good":21000,"stale":22000,"repair":23000}[lane]+leader
                cache[lane] = int(port) % 1000
                refreshes[lane] += 1
            continue
        target = int(node)
        assert cache[lane] == int(cached) == leader
        assert routes[stage][cache[lane]-1] == target
        answers.setdefault(target, set()).add(decision)
        observed[lane].append((stage, target, decision))
    rejection = "NOT_LEADER_OR_FOLLOWER:retry:refresh"
    assert "NONE" in answers[leader] and answers[leader] <= {"NONE", rejection}
    assert answers[5-leader] == {rejection}
    assert refreshes["stale"] >= 2

    def graph(lane, deadline):
        def moves(s):
            if s.phase in ("ack", "timeout"):
                return
            if s.phase == "elect":
                yield f"elect {leader}", replace(s, phase="metadata")
                return
            # Time and protocol actions interleave. No bound on retries per time bin.
            if not s.ready:
                yield "leader ready", replace(s, ready=True)
            if deadline:
                age = s.age + 1
                yield "tick", replace(s, age=age, phase="timeout" if expiry[age] else s.phase)
            if s.phase == "metadata":
                yield "refresh", replace(s, phase="route", endpoint=cache[lane])
            elif s.phase == "route":
                stage = "fixed" if s.fixed else lane
                node = routes[stage][s.endpoint-1]
                yield f"forward {node}", replace(s, phase="response", target=node)
            elif s.phase == "response":
                # Metadata can advertise the successor before it accepts writes.
                reply = "NONE" if s.ready and s.target == leader else rejection
                if reply == "NONE":
                    yield "success", replace(s, phase="ack")
                elif reply.endswith(":retry:refresh") and retry[s.age]:
                    count = min(s.misses+1, 3)
                    patch = lane == "repair" and not s.fixed and count == 3
                    yield "reject", replace(s, phase="patch" if patch else "metadata", misses=count)
            elif s.phase == "patch":
                yield "restore mapping", replace(s, fixed=True, phase="metadata")
        return sr.Model([State()], moves)

    result = {}
    for lane, trace in observed.items():
        retries = sum(decision != "NONE" for _, _, decision in trace)
        if lane != "good":
            assert retries >= 3
        outcome = (d/f"{lane}.result").read_text()
        assert outcome == ("timeout" if lane == "stale" else "ack")
        print(lane, "rejections", retries, "leader metadata replies", refreshes[lane], outcome)
        result[lane] = dict(rejections=retries, metadata=refreshes[lane], outcome=outcome)
        ack = sr.atom("ack", lambda s: s.phase == "ack")
        resolved = sr.atom("resolved", lambda s: s.phase in ("ack","timeout"))
        tick = sr.step("time advances", lambda s,a,t: a == "tick")
        readiness = sr.step("leader eventually ready", lambda s,a,t: a == "leader ready")
        for deadline in (False, True):
            m = graph(lane, deadline)
            props = [sr.invariant("only leader acknowledges", lambda s:
                                  s.phase != "ack" or (s.target == leader and s.ready)),
                     sr.reachable("can succeed", lambda s: s.phase == "ack")]
            expected = ["Verified", "Unreachable" if lane == "stale" else "Witness"]
            if deadline:
                props.append(sr.ltl("terminates with advancing time",
                                    resolved.eventually(), sr.weak(tick)))
                expected.append("Verified")
            else:
                props.append(sr.ltl("success without deadline", ack.eventually(), sr.weak(readiness)))
                expected.append("Violated" if lane == "stale" else "Verified")
            report = m.check(*props, backend="stateright-tl")
            assert report.complete and [r.verdict for r in report.results] == expected
            print(" ", report.complete, report.results[-1].name, expected[-1])
            for r in report.results:
                if r.trace:
                    m.replay(r.trace, report.mode)
                    if r.trace.cycle:
                        print("  repeat:", " -> ".join(h.action for h in r.trace.cycle))
        # Project each observed Produce response onto the deadline graph.
        # Metadata traffic is coalesced. Intermediate clock ticks are unobserved.
        s = m.initial[0]
        def take(action):
            nonlocal s
            matches = [t for a,t in m.next(s) if a == action]
            assert len(matches) == 1, (s, action)
            s = matches[0]
        take(f"elect {leader}")
        for stage, target, decision in trace:
            if s.phase == "patch":
                take("restore mapping")
            assert s.fixed == (stage == "fixed")
            take("refresh")
            take(f"forward {target}")
            if decision == "NONE":
                take("leader ready")
                take("success")
            else:
                take("reject")
        if outcome == "timeout":
            take("tick")
            take("tick")
        assert s.phase == outcome
        if lane == "good":
            # CI 50391327358, Kafka 3.8.1 / Envoy 1.33.2.
            # Correct upstream, two transient rejections, then success.
            s = m.initial[0]
            take(f"elect {leader}")
            for action in ("reject", "reject", "success"):
                take("refresh")
                take(f"forward {leader}")
                if action == "success":
                    take("leader ready")
                take(action)
            assert s.phase == "ack"
    (d/"summary.json").write_text(json.dumps(result, indent=2)+"\n")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
