"""Servidor RPC nativo del servicio de identidad."""
import os
from typing import Any, Dict, List

from common.replication import ReplicatedNode
from common.transport import RpcServer
from identity.service import IdentityService


class IdentityServer:
    """Expone IdentityService sobre RpcServer con mutaciones replicadas."""

    def __init__(
        self,
        service: IdentityService,
        node: ReplicatedNode,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        self._service = service
        self._node = node
        self._rpc = RpcServer(
            host,
            port,
            {
                "register_agent": self.register_agent,
                "deactivate_agent": self.deactivate_agent,
                "heartbeat": self.heartbeat,
                "verify_token": self.verify_token,
                "get_agent": self.get_agent,
                "list_agents": self.list_agents,
                "health": self.health,
            },
        )

    async def register_agent(self, name: str | None = None) -> Dict[str, Any]:
        """Registra un agente mediante una mutación replicada."""
        return await self._node.apply_mutation("register_agent", [name])

    async def deactivate_agent(self, agent_id: str) -> None:
        """Desactiva un agente mediante una mutación replicada."""
        await self._node.apply_mutation("deactivate_agent", [agent_id])

    async def heartbeat(self, agent_id: str, token: str) -> Dict[str, Any]:
        return await self._service.heartbeat(agent_id, token)

    async def verify_token(self, token: str) -> Dict[str, Any]:
        claims = await self._service.verify_token(token)
        return claims.model_dump()

    async def get_agent(self, agent_id: str) -> Dict[str, Any]:
        return await self._service.get_agent(agent_id)

    async def list_agents(self) -> List[Dict[str, Any]]:
        return await self._service.list_agents()

    async def health(self) -> Dict[str, Any]:
        return {
            **await self._service.health(),
            "role": self._node.role,
            "term": self._node.term,
            "pid": os.getpid(),
        }

    async def start(self) -> None:
        await self._rpc.start()

    async def stop(self) -> None:
        await self._rpc.stop()

    @property
    def port(self) -> int:
        return self._rpc.port
