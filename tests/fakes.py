from collections import deque
from typing import Any, Dict, List, Optional

from broker.store import BrokerStore
from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery, Match


class FakeRegistry:
    """Registro en memoria con estado por (agente, capacidad) y ganchos de falla.

    Renovar un agente sin entradas vivas lanza NOT_FOUND, igual que el nodo real.
    Los contadores y los ganchos permiten verificar re-publicaciones y la escalera
    de recuperación del BaseAgent.
    """

    def __init__(self):
        self.entries: Dict[Any, Dict[str, Any]] = {}
        self.publish_calls: List[Any] = []
        self.renew_calls: List[Any] = []
        self._renew_failures: deque = deque()

    async def publish(self, token: str, agent_id: str, capability: CapabilitySpec, instance_id: str) -> None:
        self.publish_calls.append((agent_id, capability.capability_id))
        self.entries[(agent_id, capability.capability_id)] = {
            "capability": capability,
            "instance_id": instance_id,
            "load": 0.0,
        }

    async def renew(self, token: str, agent_id: str, load: float = 0.0) -> None:
        self.renew_calls.append((agent_id, load))
        if self._renew_failures:
            raise self._renew_failures.popleft()
        if not any(key[0] == agent_id for key in self.entries):
            raise PlatformError("NOT_FOUND", f"Sin entradas vivas para el agente '{agent_id}'")
        for key, entry in self.entries.items():
            if key[0] == agent_id:
                entry["load"] = load

    async def withdraw(self, token: str, agent_id: str, capability_id: str) -> None:
        self.entries.pop((agent_id, capability_id), None)

    async def discover(self, query: DiscoverQuery) -> List[Match]:
        matches = []
        for (agent_id, capability_id), entry in self.entries.items():
            if capability_id == query.capability:
                matches.append(
                    Match(
                        agent_id=agent_id,
                        instance_id=entry["instance_id"],
                        capability_id=capability_id,
                        lease_expires_at=9999999999.0,
                        load=entry["load"],
                    )
                )
        return matches

    async def get_state(self, node: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
        return {
            f"{agent_id}:{capability_id}": dict(entry)
            for (agent_id, capability_id), entry in self.entries.items()
        }

    async def health(self) -> Dict[str, Any]:
        return {"node": "fake_registry", "entries": len(self.entries), "alive": len(self.entries)}

    def fail_next_renew_with(self, error: Exception) -> None:
        self._renew_failures.append(error)


class FakeIdentity:
    """Identidad en memoria con tokens simulados y gancho de falla de heartbeat."""

    def __init__(self):
        self.register_calls: List[str] = []
        self.heartbeat_calls: List[Any] = []
        self._heartbeat_failures: deque = deque()
        self._counter = 0

    async def register_agent(self, name: Optional[str] = None) -> Dict[str, Any]:
        self._counter += 1
        agent_id = f"agent-{self._counter:04d}"
        self.register_calls.append(agent_id)
        return {"agent_id": agent_id, "token": f"token-{agent_id}", "expires_at": 9999999999.0}

    async def heartbeat(self, agent_id: str, token: str) -> Dict[str, Any]:
        self.heartbeat_calls.append((agent_id, token))
        if self._heartbeat_failures:
            raise self._heartbeat_failures.popleft()
        return {"token": f"token-{agent_id}-{len(self.heartbeat_calls)}", "expires_at": 9999999999.0}

    def fail_next_heartbeat_with(self, error: Exception) -> None:
        self._heartbeat_failures.append(error)


class FakeBroker:
    def __init__(self):
        self.queues: Dict[str, List[dict]] = {}

    async def publish(self, queue: str, envelope: dict) -> str:
        if queue not in self.queues:
            self.queues[queue] = []
        self.queues[queue].append(envelope)
        return envelope.get("message_id", "msg-id")

    async def consume(self, queue: str) -> Optional[Dict[str, Any]]:
        if queue in self.queues and self.queues[queue]:
            return {"delivery_id": "del-1", "queue": queue, "attempts": 1, "envelope": self.queues[queue].pop(0)}
        return None

    async def ack(self, queue: str, delivery_id: str) -> None:
        pass

    async def nack(self, queue: str, delivery_id: str) -> None:
        pass

    async def health(self) -> Dict[str, Any]:
        return {"status": "healthy", "queues": list(self.queues.keys())}


class InMemoryAsyncBroker:
    """Broker real sobre SQLite en memoria con la interfaz async del broker.

    Mantiene el comportamiento del broker real (visibility timeout, attempts, DLQ)
    sin Ray; el store queda expuesto para que los tests inspeccionen colas y mensajes.
    """

    def __init__(self, visibility_timeout: int = 30, max_attempts: int = 3) -> None:
        self.store = BrokerStore(db_path=":memory:")
        self.visibility_timeout = visibility_timeout
        self.max_attempts = max_attempts

    async def publish(self, queue: str, envelope: dict) -> str:
        return self.store.publish(queue, envelope)

    async def consume(self, queue: str) -> Optional[Dict[str, Any]]:
        return self.store.consume(queue, visibility_timeout=self.visibility_timeout)

    async def ack(self, queue: str, delivery_id: str) -> None:
        self.store.ack(queue, delivery_id)

    async def nack(self, queue: str, delivery_id: str) -> None:
        self.store.nack(queue, delivery_id, max_attempts=self.max_attempts)