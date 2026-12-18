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
processes = []
frames = []
probes = {}
repaired = False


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


async def proxy(lane, fixed=False):
    n = lanes[lane]
    listeners, clusters = [], []
    def address(port):
        return {"socket_address": {"address":"127.0.0.1", "port_value":port}}
    for i in nodes:
        dest = i if fixed or lane == "good" or i == 1 else 5-i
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
    label = "fixed" if fixed else lane
    path = out / (label+".json")
    path.write_text(json.dumps({"static_resources":{"listeners":listeners,
                                                     "clusters":clusters}}, indent=2))
    p = start(label+".log", envoy, "--disable-hot-restart", "--concurrency", "1", "-c", path)
    await wait_until(lambda: "starting main dispatch loop" in (out/(label+".log")).read_text(), 10, p)
    # Send a Kafka ApiVersions v0 request to each listener and identify
    # which upstream tap actually received it, even if broker 1 is down.
    for i in nodes:
        cid = 900000 + n*100 + i + (10 if fixed else 0)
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
                pending[cid] = (api, ver)
                dst.write(data)
                await dst.drain()
                data = await frame(r)

        async def replies():
            while True:
                data = await frame(src)
                cid, = struct.unpack_from(">i", data, 4)
                api, ver = pending.pop(cid)
                if api in (0,3):
                    stage = "fixed" if repaired and lane == "repair" else lane
                    row = (stage, node, api, ver, int((out/"killed").exists()))
                    (out/f"{len(frames)}.bin").write_bytes(data[4:])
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


async def experiment(work):
    global repaired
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
    servers = [await asyncio.start_server(lambda r,w,l=l,i=i: tap(r,w,l,i),
               "127.0.0.1", (n+3)*1000+i) for l,n in lanes.items() for i in nodes]
    proxies = {l:await proxy(l) for l in lanes}
    client = start("client.log","java","-cp",os.environ["KAFKA_LIBS"],"Failover.java",out)
    await wait_until((out/"kill").exists, 100, client, *brokers)
    brokers[0].kill()
    if brokers[0].wait(timeout=10) != -9:
        raise RuntimeError("Broker did not exit by SIGKILL")
    (out/"killed").touch()
    print("Killed partition leader 1 after three warm writes", flush=True)
    await wait_until(lambda: sum(l=="repair" and api==0 and post for l,_,api,_,post in frames)>=3,
                     90, client, *brokers[1:])
    proxies["repair"].terminate()
    await wait_until(lambda: proxies["repair"].poll() is not None, 5)
    repaired = True
    await proxy("repair", True)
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
