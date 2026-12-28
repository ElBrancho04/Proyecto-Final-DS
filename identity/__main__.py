"""Punto de entrada de los procesos nativos de identidad."""
import argparse
import asyncio
import signal

from common import topology
from common.replication import ReplicatedNode, mirror_port
from common.topology import ROLE_IDENTITY
from identity.server import IdentityServer
from identity.service import IdentityService


async def _run_replica(replica: int) -> None:
    addrs = topology.addresses(ROLE_IDENTITY)
    host, main_port = addrs[replica - 1]
    peer_host, peer_port = addrs[1 - (replica - 1)]

    service = IdentityService(db_path=f"data/identity-{replica}.db")
    node = ReplicatedNode(
        "identity",
        replica,
        main_port,
        mirror_port(main_port),
        (peer_host, mirror_port(peer_port)),
        mutate=service.mutate,
        apply_transition=service.apply_transition,
        snapshot=service.snapshot,
        restore_snapshot=service.restore_snapshot,
        term_path=f"data/identity-{replica}.term",
    )
    server = IdentityServer(service, node, host=host, port=main_port)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    try:
        await node.start()
        await server.start()
        await stop_event.wait()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        await server.stop()
        await node.stop()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(prog="identity")
    parser.add_argument("--replica", type=int, choices=(1, 2), required=True)
    args = parser.parse_args(argv)
    asyncio.run(_run_replica(args.replica))


if __name__ == "__main__":
    main()
