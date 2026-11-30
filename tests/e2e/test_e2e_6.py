import asyncio
import json
import os
from contextlib import suppress

import pytest

from runtime import launch_agents
from sdk.platform_client import PlatformClient

REPLACEMENT_INSTANCE = "e6"
FAILOVER_IDENTITY_FILE = os.path.abspath(os.path.join("data", "agents", "failover.json"))


@pytest.mark.asyncio
async def test_replacement_completes_task_after_instance_failure():
    """F1: el único servidor de math.mul muere; el flujo queda en reintento y el
    reemplazo que aparece después del primer fallo lo completa."""
    client = PlatformClient()
    replacement_name = launch_agents.actor_name("failover", REPLACEMENT_INSTANCE)

    # Fija la expiración del lease del agente a punto de morir en ~15 s: sin esto,
    # una entrada ya vencida convertiría el reintento en UNAVAILABLE prematuro
    with open(FAILOVER_IDENTITY_FILE, encoding="utf-8") as f:
        identity = json.load(f)
    await client.renew_lease(identity["token"], identity["agent_id"])

    launch_agents.kill_service("agent-failover-base")
    task_id = await client.create_task(steps=["math.mul"], input_data={"a": 3, "b": 4})

    # El primer intento agota el timeout del executor (~11 s) contra una cola sin
    # consumidor; el reemplazo entra después de ese fallo y consume el request pendiente
    try:
        await asyncio.sleep(12)
        launch_agents.spawn_agent("failover", instance_id=REPLACEMENT_INSTANCE)

        task = await client.wait_task(task_id, timeout_s=60)
    finally:
        with suppress(Exception):
            launch_agents.kill_service(replacement_name)
        launch_agents.spawn_agent("failover", instance_id="base")

    assert task["state"] == "COMPLETED"
    assert task["task_id"] == task_id
    assert task["output"] == {"result": 12}
    assert task["steps"][0]["attempt"] >= 2

    types = [e["type"] for e in task["task_events"]]
    assert "STEP_RETRY" in types
    assert "STEP_REASSIGNED" in types