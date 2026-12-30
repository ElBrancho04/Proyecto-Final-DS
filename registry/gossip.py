"""Anti-entropía entre nodos de registro: intercambio push-pull de estado completo.

El transporte (`talk`) es el único contacto con el exterior y debe exponer dos
métodos async: get_state(peer) -> dict y merge(peer, state) -> None. Este módulo
no conoce el transporte concreto: en la Fase 2 se usa TcpPeerTalk sobre RPC TCP.
"""

import asyncio
import random
from typing import List

from common.logging import log_event
from common.transport import RpcClient


class TcpPeerTalk:
    """Transporte de gossip entre nodos sobre RPC TCP."""

    def __init__(self, peer_addresses: list[tuple[str, int]]) -> None:
        self._clients = {
            address: RpcClient(address, timeout_s=3.0)
            for address in peer_addresses
        }

    async def get_state(self, peer: tuple[str, int]) -> dict:
        return await self._clients[peer].call("get_state")

    async def merge(self, peer: tuple[str, int], state: dict) -> None:
        await self._clients[peer].call("merge", state)

    async def close(self) -> None:
        for client in self._clients.values():
            await client.close()


async def gossip_once(service, peer: tuple[str, int], talk) -> None:
    """Una ronda con un par: pull del estado remoto y push del propio.

    El pull va primero: al empujar después de fusionar, el par recibe también lo
    que acabamos de aprender de él, lo que acelera la convergencia.
    """
    remote_state = await talk.get_state(peer)
    if remote_state:
        await service.merge(remote_state)
    await talk.merge(peer, await service.get_state())


async def run_gossip_loop(
    service, peers: List[tuple[str, int]], talk
) -> None:
    """Bucle anti-entropía: cada gossip_s segundos elige un par al azar e intercambia estado.

    Los fallos de un par (proceso muerto o dirección no disponible) se registran y no
    detienen el bucle: un nodo vivo nunca debe caer por un vecino caído.
    """
    while True:
        await asyncio.sleep(service.gossip_s)
        candidates = [p for p in peers if p != service.node_id]
        if not candidates:
            continue
        peer = random.choice(candidates)
        try:
            await gossip_once(service, peer, talk)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log_event(
                "GOSSIP_PEER_UNAVAILABLE",
                service.node_id,
                correlation_id="N/A",
                peer=peer,
                error=str(exc),
            )