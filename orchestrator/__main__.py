"""Punto de entrada de los procesos nativos del orquestador."""
import argparse
import asyncio
import signal

from broker.client import BrokerClient
from common import topology
from common.replication import ReplicatedNode, mirror_port
from common.topology import ROLE_ORCHESTRATOR
from orchestrator.server import OrchestratorServer
from orchestrator.service import OrchestratorService
from orchestrator.store import OrchestratorStore
from orchestrator.task_store import ReplicatedTaskStore
from registry.client import NativeRegistryClient


async def _run_replica(replica: int) -> None:
    addrs = topology.addresses(ROLE_ORCHESTRATOR)
    host, main_port = addrs[replica - 1]
    peer_host, peer_port = addrs[1 - (replica - 1)]

    store_local = OrchestratorStore(db_path=f"data/orchestrator-{replica}.db")
    node = ReplicatedNode(
        "orchestrator",
        replica,
        main_port,
        mirror_port(main_port),
        (peer_host, mirror_port(peer_port)),
        mutate=store_local.mutate,
        apply_transition=store_local.apply_transition,
        snapshot=store_local.snapshot,
        restore_snapshot=store_local.restore_snapshot,
        term_path=f"data/orchestrator-{replica}.term",
    )
    task_store = ReplicatedTaskStore(store_local, node)
    registry = NativeRegistryClient()
    broker = BrokerClient()
    service = OrchestratorService(
        store=task_store,
        registry=registry,
        broker=broker,
    )
    server = OrchestratorServer(service, node, host=host, port=main_port)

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
        await registry.close()
        await broker.close()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(prog="orchestrator")
    parser.add_argument("--replica", type=int, choices=(1, 2), required=True)
    args = parser.parse_args(argv)
    asyncio.run(_run_replica(args.replica))


if __name__ == "__main__":
    main()
