"""Loopback test fixture between Envoy and Kafka. Drop one Produce reply."""
import asyncio
from pathlib import Path
import struct
import sys

out = Path(sys.argv[1])
dropped = False


async def frame(reader):
    header = await reader.readexactly(4)
    size, = struct.unpack(">i", header)
    if not 4 <= size <= 16 * 1024 * 1024:
        raise ValueError(size)
    return header + await reader.readexactly(size)


async def connect(client, downstream):
    broker, upstream = await asyncio.open_connection("127.0.0.1", 39092)
    pending = {}

    async def requests():
        while True:
            data = await frame(client)
            api, version, cid = struct.unpack_from(">hhi", data, 4)
            pending[cid] = (api, version)
            upstream.write(data)
            await upstream.drain()

    async def responses():
        global dropped
        while True:
            data = await frame(broker)
            cid, = struct.unpack_from(">i", data, 4)
            api, version = pending.pop(cid)
            if api == 0:
                with (out / "produce.log").open("a") as log:
                    print(cid, version, "forward" if dropped else "drop", file=log)
                if not dropped:
                    dropped = True
                    (out / "reply.bin").write_bytes(struct.pack(">h", version) + data[4:])
                    return
            downstream.write(data)
            await downstream.drain()

    tasks = [asyncio.create_task(f()) for f in (requests, responses)]
    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in tasks:
        task.cancel()
    for writer in (upstream, downstream):
        writer.close()
    for result in await asyncio.gather(*tasks, return_exceptions=True):
        if isinstance(result, Exception) and not isinstance(
                result, (asyncio.IncompleteReadError, ConnectionError)):
            raise result


async def main():
    async with await asyncio.start_server(connect, "127.0.0.1", 29092) as server:
        (out / "ready").touch()
        await server.serve_forever()


asyncio.run(main())
