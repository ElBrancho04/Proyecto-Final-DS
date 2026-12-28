"""Tests de los nodos nativos de registro con gossip TCP."""
import asyncio
import itertools

import pytest

from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery
from common.transport import FailoverRpcClient, RpcClient
from identity.jwt_utils import issue_jwt
from registry.node import RegistryNodeService
from registry.server import RegistryServer
from registry.state import make_key

SECRET = "test-secret-32-bytes-for-hs256-rfc7518"

_registry_ports = itertools.count(7700)


async def wait_until(predicate, timeout_s: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condición no alcanzada antes del timeout")
        await asyncio.sleep(0.01)


def _token(agent_id: str) -> str:
    return issue_jwt(agent_id, SECRET)


def _capability() -> CapabilitySpec:
    return CapabilitySpec(capability_id="math.add", name="Sumar")


async def build_registry(tmp_path, n: int = 3):
    addresses = [("127.0.0.1", next(_registry_ports)) for _ in range(n)]
    services = [
        RegistryNodeService(
            node_id=f"registry{index}",
            lease_s=15,
            gossip_s=0.05,
            secret=SECRET,
        )
        for index in range(1, n + 1)
    ]
    servers = [
        RegistryServer(
            service,
            host="127.0.0.1",
            port=addresses[pos][1],
            peer_addresses=[entry for j, entry in enumerate(addresses) if j != pos],
        )
        for pos, service in enumerate(services)
    ]
    for server in servers:
        await server.start()
    return {"services": services, "servers": servers, "addresses": addresses}


async def stop_all(registry) -> None:
    for server in registry["servers"]:
        await server.stop()


async def _publish_to_first(registry, agent_id: str, instance_id: str = "inst-1") -> None:
    client = RpcClient(registry["addresses"][0], timeout_s=1.0)
    try:
        await client.call(
            "publish",
            _token(agent_id),
            agent_id,
            _capability().model_dump(),
            instance_id,
        )
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_publish_visible_on_all_three(tmp_path):
    registry = await build_registry(tmp_path)
    try:
        agent_id = "agent-1"
        await _publish_to_first(registry, agent_id)
        key = make_key(agent_id, "math.add")

        await wait_until(
            lambda: all(
                key in service.state for service in registry["services"]
            ),
            timeout_s=3.0,
        )
        assert all(
            key in service.state for service in registry["services"]
        )
    finally:
        await stop_all(registry)


@pytest.mark.asyncio
async def test_gossip_preserves_origin(tmp_path):
    registry = await build_registry(tmp_path)
    try:
        agent_id = "agent-1"
        await _publish_to_first(registry, agent_id)
        key = make_key(agent_id, "math.add")

        await wait_until(
            lambda: key in registry["services"][2].state, timeout_s=3.0
        )

        client = RpcClient(registry["addresses"][2], timeout_s=1.0)
        try:
            state = await client.call("get_state")
        finally:
            await client.close()
        assert state[key]["origin_node"] == "registry1"
    finally:
        await stop_all(registry)


@pytest.mark.asyncio
async def test_discover_survives_node_death(tmp_path):
    registry = await build_registry(tmp_path)
    failover = None
    try:
        agent_id = "agent-1"
        await _publish_to_first(registry, agent_id)
        key = make_key(agent_id, "math.add")
        await wait_until(
            lambda: key in registry["services"][1].state, timeout_s=3.0
        )

        await registry["servers"][0].stop()

        failover = FailoverRpcClient(
            registry["addresses"], timeout_s=1.0, connect_timeout_s=0.2
        )
        query = DiscoverQuery(capability="math.add")
        matches = await failover.call("discover", query.model_dump())

        assert len(matches) == 1
        assert matches[0]["agent_id"] == agent_id
        assert matches[0]["instance_id"] == "inst-1"
    finally:
        if failover is not None:
            await failover.close()
        await stop_all(registry)


@pytest.mark.asyncio
async def test_publish_auth_error_propagates(tmp_path):
    registry = await build_registry(tmp_path)
    client = RpcClient(registry["addresses"][0], timeout_s=1.0)
    try:
        agent_id = "agent-1"
        with pytest.raises(PlatformError) as exc:
            await client.call(
                "publish",
                "token-invalido",
                agent_id,
                _capability().model_dump(),
                "inst-1",
            )
        assert exc.value.code == "AUTH_ERROR"

        key = make_key(agent_id, "math.add")
        assert all(key not in service.state for service in registry["services"])
    finally:
        await client.close()
        await stop_all(registry)


@pytest.mark.asyncio
async def test_renew_not_found_propagates(tmp_path):
    registry = await build_registry(tmp_path)
    client = RpcClient(registry["addresses"][0], timeout_s=1.0)
    try:
        agent_id = "agente-desconocido"
        with pytest.raises(PlatformError) as exc:
            await client.call("renew", _token(agent_id), agent_id, 0.0)
        assert exc.value.code == "NOT_FOUND"
        assert all(not service.state for service in registry["services"])
    finally:
        await client.close()
        await stop_all(registry)
