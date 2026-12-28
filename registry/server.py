"""Servidor RPC nativo de un nodo de registro con gossip TCP."""
import asyncio
import os
from typing import Any, Dict, List

from common.models import CapabilitySpec, DiscoverQuery
from common.transport import RpcServer
from registry.gossip import TcpPeerTalk, run_gossip_loop
from registry.node import RegistryNodeService


class RegistryServer:
    """Expone RegistryNodeService sobre RpcServer con gossip entre pares."""

    def __init__(
        self,
        service: RegistryNodeService,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        peer_addresses: list[tuple[str, int]],
    ) -> None:
        self._service = service
        self._peer_addresses = list(peer_addresses)
        self._rpc = RpcServer(
            host,
            port,
            {
                "publish": self.publish,
                "renew": self.renew,
                "withdraw": self.withdraw,
                "discover": self.discover,
                "merge": self.merge,
                "get_state": self.get_state,
                "health": self.health,
            },
        )
        self._talk: TcpPeerTalk | None = None
        self._purge_task: asyncio.Task[None] | None = None
        self._gossip_task: asyncio.Task[None] | None = None

    async def publish(
        self,
        token: str,
        agent_id: str,
        capability_dict: dict,
        instance_id: str,
    ) -> None:
        capability = CapabilitySpec.model_validate(capability_dict)
        await self._service.publish(token, agent_id, capability, instance_id)

    async def renew(self, token: str, agent_id: str, load: float = 0.0) -> None:
        await self._service.renew(token, agent_id, load)

    async def withdraw(self, token: str, agent_id: str, capability_id: str) -> None:
        await self._service.withdraw(token, agent_id, capability_id)

    async def discover(self, query_dict: dict) -> List[Dict[str, Any]]:
        query = DiscoverQuery.model_validate(query_dict)
        matches = await self._service.discover(query)
        return [match.model_dump() for match in matches]

    async def merge(self, remote_state: dict) -> None:
        await self._service.merge(remote_state)

    async def get_state(self) -> dict:
        return await self._service.get_state()

    async def health(self) -> Dict[str, Any]:
        return {
            **await self._service.health(),
            "pid": os.getpid(),
        }

    async def start(self) -> None:
        if self._talk is not None:
            return
        talk = TcpPeerTalk(self._peer_addresses)
        await self._rpc.start()
        self._talk = talk
        self._purge_task = asyncio.create_task(self._service.run_purge_loop())
        self._gossip_task = asyncio.create_task(
            run_gossip_loop(self._service, self._peer_addresses, talk)
        )

    async def stop(self) -> None:
        tasks = []
        for task in (self._purge_task, self._gossip_task):
            if task is not None:
                task.cancel()
                tasks.append(task)
        self._purge_task = None
        self._gossip_task = None
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        talk, self._talk = self._talk, None
        if talk is not None:
            await talk.close()
        await self._rpc.stop()

    @property
    def port(self) -> int:
        return self._rpc.port
