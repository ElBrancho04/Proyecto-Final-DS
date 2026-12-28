"""Punto de entrada de los procesos nativos del broker."""
import argparse
import asyncio
import signal

from broker.server import BrokerServer
from broker.store import BrokerStore
from common import topology
from common.replication import ReplicatedNode, mirror_port
from common.topology import ROLE_BROKER


async def _run_replica(replica: int, reaper: bool) -> None:
    addrs = topology.addresses(ROLE_BROKER)
    host, main_port = addrs[replica - 1]
    peer_host, peer_port = addrs[1 - (replica - 1)]

    store = BrokerStore(db_path=f"data/broker-{replica}.db")
    # El servidor se crea primero para usar server.mutate como callback;
    # el nodo replicado se adjunta después y completa la referencia circular.
    server = BrokerServer(
        store,
        host=host,
        port=main_port,
        start_reaper=reaper,
    )
    node = ReplicatedNode(
        "broker",
        replica,
        main_port,
        mirror_port(main_port),
        (peer_host, mirror_port(peer_port)),
        mutate=server.mutate,
        apply_transition=server.apply_transition,
        snapshot=server.snapshot,
        restore_snapshot=server.restore_snapshot,
        term_path=f"data/broker-{replica}.term",
    )
    server.attach_node(node)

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
    parser = argparse.ArgumentParser(prog="broker")
    parser.add_argument("--replica", type=int, choices=(1, 2), required=True)
    parser.add_argument(
        "--reaper",
        action="store_true",
        help="activa el bucle del reaper en este proceso",
    )
    args = parser.parse_args(argv)
    asyncio.run(_run_replica(args.replica, args.reaper))


if __name__ == "__main__":
    main()
