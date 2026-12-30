"""Cliente del servicio de identidad sobre RPC TCP con failover."""
from typing import Any, Dict, List, Optional

from common import topology
from common.models import Claims
from common.transport import FailoverRpcClient


class IdentityClient:
    """Cliente nativo del servicio de identidad con conmutación primario→standby."""

    def __init__(
        self,
        addresses: Optional[list[tuple[str, int]]] = None,
        *,
        timeout_s: float = 10.0,
    ) -> None:
        if addresses is None:
            addresses = topology.addresses(topology.ROLE_IDENTITY)
        self._client = FailoverRpcClient(addresses, timeout_s=timeout_s)

    async def register_agent(self, name: Optional[str] = None) -> Dict[str, Any]:
        return await self._client.call("register_agent", name)

    async def heartbeat(self, agent_id: str, token: str) -> Dict[str, Any]:
        return await self._client.call("heartbeat", agent_id, token)

    async def verify_token(self, token: str) -> Claims:
        claims = await self._client.call("verify_token", token)
        return Claims.model_validate(claims)

    async def deactivate_agent(self, agent_id: str) -> None:
        await self._client.call("deactivate_agent", agent_id)

    async def get_agent(self, agent_id: str) -> Dict[str, Any]:
        return await self._client.call("get_agent", agent_id)

    async def list_agents(self) -> List[Dict[str, Any]]:
        return await self._client.call("list_agents")

    async def health(self) -> Dict[str, Any]:
        return await self._client.call("health")

    async def close(self) -> None:
        """Cierra las conexiones RPC del cliente."""
        await self._client.close()
