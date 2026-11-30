import pytest

from sdk.platform_client import PlatformClient


@pytest.mark.asyncio
async def test_real_workflow_completes_on_cluster():
    # Cadena vertical completa: workflow-base -> orquestador real -> echo/math/failover base
    client = PlatformClient()
    reply = await client.request(
        "workflow.echo_math", {"text": "hola", "a": 2, "b": 5, "k": 3}, timeout_s=30
    )
    assert reply["type"] == "response"
    assert reply["payload"] == {"result": 21}