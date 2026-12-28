"""Punto de entrada de los procesos nativos del registro."""
import argparse
import asyncio
import signal

from common import topology
from common.config import GOSSIP_S, JWT_SECRET, LEASE_S
from common.topology import ROLE_REGISTRY
from registry.node import RegistryNodeService
from registry.server import RegistryServer


async def _run_node(index: int) -> None:
    addrs = topology.addresses(ROLE_REGISTRY)
    host, main_port = addrs[index - 1]
    peers = [entry for pos, entry in enumerate(addrs) if pos != index - 1]

    service = RegistryNodeService(
        node_id=f"registry{index}",
        lease_s=LEASE_S,
        gossip_s=GOSSIP_S,
        secret=JWT_SECRET,
    )
    server = RegistryServer(
        service, host=host, port=main_port, peer_addresses=peers
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    try:
        await server.start()
        await stop_event.wait()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        await server.stop()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(prog="registry")
    parser.add_argument("--index", type=int, choices=(1, 2, 3), required=True)
    args = parser.parse_args(argv)
    asyncio.run(_run_node(args.index))


if __name__ == "__main__":
    main()
