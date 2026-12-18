"""Local three-node KRaft experiment. Only processes started here are stopped."""
import asyncio
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import time
import uuid
import base64

kafka, envoy, out = map(Path, sys.argv[1:])
nodes = (1, 2, 3)
lanes = {"good": 21, "stale": 22, "repair": 23}
kip = kafka.name.endswith("-4.4.0")
if kip:
    lanes["unchecked"] = 33
    lanes["isolated"] = 34
mismatch = {lane:asyncio.Event() for lane in ("repair","isolated")}
processes = []
frames = []
probes = {}
repaired = set()


def start(log, *cmd):
    with (out / log).open("w") as f:
        p = subprocess.Popen(cmd, stdout=f, stderr=f)
    processes.append(p)
    return p


async def wait_until(test, timeout, *watch):
    end = time.monotonic() + timeout
    while not test():
        for p in watch:
            if p.poll() is not None:
                raise RuntimeError(f"Unexpected exit {p.args[0]} ({p.returncode}), see {out}")
        if time.monotonic() > end:
            raise TimeoutError(str(test))
        await asyncio.sleep(.05)


def config(node, work):
    voters = ",".join(f"{i}@127.0.0.1:{32000+i}" for i in nodes)
    internal = f"INTERNAL://127.0.0.1:{31000+node}"
    listen = [internal, f"CONTROLLER://127.0.0.1:{32000+node}"]
    advertised = [internal]
    for lane, n in lanes.items():
        listen.append(f"{lane.upper()}://127.0.0.1:{(n+6)*1000+node}")
        advertised.append(f"{lane.upper()}://127.0.0.1:{n*1000+node}")
    protocols = ",".join(x.split(":")[0]+":PLAINTEXT" for x in listen)
    path = work / f"{node}.properties"
    path.write_text(f"""process.roles=broker,controller
node.id={node}
controller.quorum.voters={voters}
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners={','.join(listen)}
advertised.listeners={','.join(advertised)}
listener.security.protocol.map={protocols}
log.dirs={work}/data{node}
num.network.threads=2
num.io.threads=4
broker.session.timeout.ms=6000
broker.heartbeat.interval.ms=1000
""")
    return path


def fixed_name(lane):
    return "fixed" if lane=="repair" else "restored"


async def proxy(lane, fixed=False, warm=False):
    n = lanes[lane]
    listeners, clusters = [], []
    def address(port):
        return {"socket_address": {"address":"127.0.0.1", "port_value":port}}
    for i in nodes:
        dest = i if warm or fixed or lane == "good" or i == 1 else 5-i
        name = f"broker{i}"
        tcp = {"@type":"type.googleapis.com/envoy.extensions.filters.network.tcp_proxy.v3.TcpProxy",
               "cluster":name, "stat_prefix":name}
        filt = {"name":"envoy.filters.network.tcp_proxy", "typed_config":tcp}
        listeners.append({"name":name, "address":address(n*1000+i),
                          "filter_chains":[{"filters":[filt]}]})
        endpoint = {"endpoint":{"address":address((n+3)*1000+dest)}}
        clusters.append({"name":name, "connect_timeout":"1s", "type":"STATIC",
                         "load_assignment":{"cluster_name":name,
                         "endpoints":[{"lb_endpoints":[endpoint]}]}})
    label = "warm-"+lane if warm else (fixed_name(lane) if fixed else lane)
    path = out / (label+".json")
    path.write_text(json.dumps({"static_resources":{"listeners":listeners,
                                                     "clusters":clusters}}, indent=2))
    p = start(label+".log", envoy, "--disable-hot-restart", "--concurrency", "1", "-c", path)
    await wait_until(lambda: "starting main dispatch loop" in (out/(label+".log")).read_text(), 10, p)
    # Send a Kafka ApiVersions v0 request to each listener and identify
    # which upstream tap actually received it, even if broker 1 is down.
    for i in nodes:
        cid = 900000 + n*100 + i + (20 if warm else 10 if fixed else 0)
        _, w = await asyncio.open_connection("127.0.0.1", n*1000+i)
        w.write(struct.pack(">ihhih", 10, 18, 0, cid, 0))
        await w.drain()
        await wait_until(lambda: cid in probes, 3, p)
        w.close()
        routes.setdefault(label, []).append(probes[cid])
    return p


routes = {}


async def frame(r):
    head = await r.readexactly(4)
    length, = struct.unpack(">i", head)
    if not 4 <= length <= 16*1024*1024:
        raise ValueError(length)
    return head + await r.readexactly(length)


async def tap(r, w, lane, node):
    writers = [w]
    tasks = []
    try:
        first = await frame(r)
        cid, = struct.unpack_from(">i", first, 8)
        if 900000 <= cid < 910000:
            probes[cid] = node
            return
        src, dst = await asyncio.open_connection("127.0.0.1", (lanes[lane]+6)*1000+node)
        writers.append(dst)
        pending = {}

        async def requests(data):
            while True:
                api, ver, cid = struct.unpack_from(">hhi", data, 4)
                pending[cid] = (api, ver, data if api == 18 else None)
                dst.write(data)
                await dst.drain()
                data = await frame(r)

        async def replies():
            while True:
                data = await frame(src)
                cid, = struct.unpack_from(">i", data, 4)
                api, ver, request = pending.pop(cid)
                if api in (0,3) or (kip and api == 18):
                    stage = fixed_name(lane) if lane in repaired else lane
                    row = (stage, node, api, ver, int((out/"killed").exists()))
                    (out/f"{len(frames)}.bin").write_bytes(data[4:])
                    if api == 18:
                        (out/f"{len(frames)}.req").write_bytes(request[4:])
                        # ApiVersions uses response header v0. The error follows correlation ID.
                        if (stage in mismatch and ver == 5 and (stage=="isolated" or (out/f"{stage}.pending").exists())
                                and struct.unpack_from(">h", data, 8)[0] == 129 and not mismatch[stage].is_set()):
                            (out/f"{stage}.trigger").write_text(str(len(frames)))
                            mismatch[stage].set()
                    frames.append(row)
                w.write(data)
                await w.drain()
        tasks = [asyncio.create_task(requests(first)), asyncio.create_task(replies())]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in done:
            t.result()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for writer in writers:
            writer.close()


async def restore(lane, proxies, client):
    if kip:
        await wait_until(mismatch[lane].is_set, 40, client)
        print(lane, "KIP-1242 mismatch triggered route repair", flush=True)
        checks = (out/"probe").read_text().splitlines()
        if any(f"{node} match NONE" not in checks for node in (2,3)):
            raise RuntimeError("Upstream identity validation failed")
    proxies[lane].terminate()
    await wait_until(lambda: proxies[lane].poll() is not None, 5)
    repaired.add(lane)
    proxies[lane] = await proxy(lane, True)


async def experiment(work):
    cluster = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    configs = [config(i, work) for i in nodes]
    formats = [start(f"format{i}", kafka/"bin/kafka-storage.sh", "format", "-t", cluster, "-c", path)
               for i, path in enumerate(configs)]
    await wait_until(lambda: all(p.poll() is not None for p in formats), 60)
    assert all(p.returncode == 0 for p in formats)
    brokers = [start(f"broker{i}.log", kafka/"bin/kafka-server-start.sh", path)
               for i, path in zip(nodes, configs)]
    await wait_until(lambda: all("Kafka Server started" in (out/f"broker{i}.log").read_text()
                                 for i in nodes), 100, *brokers)
    if kip:
        probe = start("probe.log","java","-cp",os.environ["KAFKA_LIBS"],
                      "kafka44/Probe.java",cluster,out)
        await wait_until(lambda: probe.poll() is not None, 40)
        if probe.returncode != 0:
            raise RuntimeError((out/"probe.log").read_text())
    servers = [await asyncio.start_server(lambda r,w,l=l,i=i: tap(r,w,l,i),
               "127.0.0.1", (n+3)*1000+i) for l,n in lanes.items() for i in nodes]
    proxies = {l:await proxy(l, warm=kip and l!="good") for l in lanes}
    client = start("client.log","java","-cp",os.environ["KAFKA_LIBS"],"Failover.java",out)
    await wait_until((out/"kill").exists, 100, client, *brokers)
    brokers[0].kill()
    if brokers[0].wait(timeout=10) != -9:
        raise RuntimeError("Broker did not exit by SIGKILL")
    (out/"killed").touch()
    print("Killed partition leader 1 after three warm writes", flush=True)
    if kip:
        await wait_until((out/"after").exists, 90, client, *brokers[1:])
        for lane in ("stale","unchecked","repair","isolated"):
            proxies[lane].terminate()
            await wait_until(lambda: proxies[lane].poll() is not None, 5)
            proxies[lane] = await proxy(lane)
        (out/"mapped").touch()
        await asyncio.gather(*(restore(lane,proxies,client) for lane in mismatch))
    else:
        await wait_until(lambda: sum(l=="repair" and api==0 and post for l,_,api,_,post in frames)>=3,
                         90, client, *brokers[1:])
        await restore("repair",proxies,client)
    await wait_until(lambda: client.poll() is not None, 60, *brokers[1:])
    print((out/"client.log").read_text(), flush=True)
    assert client.returncode == 0
    for server in servers:
        server.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        try:
            asyncio.run(experiment(Path(temp)))
        finally:
            for p in processes:
                if p.poll() is None:
                    p.terminate()
            for p in processes:
                try:
                    p.wait(timeout=10)
                except TimeoutError:
                    p.kill()
                    p.wait()
            (out/"routes.json").write_text(json.dumps(routes))
            (out/"frames").write_text("".join(" ".join(map(str,row))+"\n" for row in frames))
