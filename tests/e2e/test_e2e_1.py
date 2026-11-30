import json
import os
from contextlib import suppress

import pytest

from runtime import launch_agents
from sdk.platform_client import PlatformClient

IDENTITY_FILE = os.path.abspath(os.path.join("data", "agents", "e2e1-echo.json"))
INSTANCE = "e1"


def agent_name() -> str:
    return launch_agents.actor_name("echo", INSTANCE)


@pytest.mark.asyncio
async def test_agent_id_survives_restart():
    """El agent_id persiste en el archivo de identidad y en el servicio a través del reinicio."""
    client = PlatformClient()
    if os.path.exists(IDENTITY_FILE):
        os.remove(IDENTITY_FILE)

    handle = launch_agents.spawn_agent("echo", instance_id=INSTANCE, identity_file=IDENTITY_FILE)
    try:
        first_id = (await handle.health.remote())["agent_id"]

        launch_agents.kill_agent(handle, name=agent_name())

        respawned = launch_agents.spawn_agent("echo", instance_id=INSTANCE, identity_file=IDENTITY_FILE)
        assert (await respawned.health.remote())["agent_id"] == first_id

        # El servicio de identidad conserva al agente: el token persistido renueva
        with open(IDENTITY_FILE, encoding="utf-8") as f:
            token = json.load(f)["token"]
        renewed = await client.heartbeat(first_id, token)
        assert renewed["token"] != token
        assert renewed["expires_at"] > 0
    finally:
        with suppress(Exception):
            launch_agents.kill_service(agent_name())