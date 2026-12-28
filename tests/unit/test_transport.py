import asyncio
import socket

import pytest
import pytest_asyncio

from common.errors import PlatformError
from common.transport import (
    STREAM_LIMIT,
    PeerUnavailable,
    RequestTimeout,
    RpcClient,
    RpcServer,
    receive_message,
    send_message,
)


async def _ping(value):
    return {"pong": value}


async def _fail_platform():
    raise PlatformError("AUTH_ERROR", "token inválido")


async def _fail_unexpected():
    raise ValueError("boom")


async def _slow(seconds):
    await asyncio.sleep(seconds)
    return {"slept": seconds}


@pytest.fixture
def handlers():
    return {
        "ping": _ping,
        "fail_platform": _fail_platform,
        "fail_unexpected": _fail_unexpected,
        "slow": _slow,
    }


@pytest_asyncio.fixture
async def server(handlers):
    rpc_server = RpcServer("127.0.0.1", 0, handlers)
    await rpc_server.start()
    try:
        yield rpc_server
    finally:
        await rpc_server.stop()


@pytest_asyncio.fixture
async def client(server):
    rpc_client = RpcClient(("127.0.0.1", server.port), timeout_s=1.0)
    try:
        yield rpc_client
    finally:
        await rpc_client.close()


@pytest.mark.asyncio
async def test_send_receive_roundtrip_with_accents_and_arbitrary_keys():
    received: asyncio.Future[dict] = asyncio.get_running_loop().create_future()

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            message = await receive_message(reader)
            received.set_result(message)
            await send_message(writer, message)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handler, "127.0.0.1", 0, limit=STREAM_LIMIT)
    port = server.sockets[0].getsockname()[1]
    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, limit=STREAM_LIMIT
        )
        payload = {
            "saludo": "canción del niño",
            "clave arbitraria ñ": {"lista": ["á", "é", "í", "ó", "ú"]},
            "": None,
        }

        await send_message(writer, payload)
        reply = await receive_message(reader)

        assert await received == payload
        assert reply == payload
        writer.close()
        await writer.wait_closed()
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_call_returns_handler_result(client):
    result = await client.call("ping", "hola")

    assert result == {"pong": "hola"}


@pytest.mark.asyncio
async def test_platform_error_travels_to_client(client):
    with pytest.raises(PlatformError) as exc:
        await client.call("fail_platform")

    assert exc.value.code == "AUTH_ERROR"
    assert exc.value.details == "token inválido"


@pytest.mark.asyncio
async def test_unexpected_exception_returns_internal_error(client):
    with pytest.raises(PlatformError) as exc:
        await client.call("fail_unexpected")

    assert exc.value.code == "INTERNAL_ERROR"
    assert exc.value.details == "boom"


@pytest.mark.asyncio
async def test_unknown_method_returns_error(client):
    with pytest.raises(PlatformError) as exc:
        await client.call("metodo_inexistente")

    assert exc.value.code == "UNKNOWN_METHOD"


@pytest.mark.asyncio
async def test_client_disconnect_does_not_kill_server(server, client):
    _, raw_writer = await asyncio.open_connection(
        "127.0.0.1", server.port, limit=STREAM_LIMIT
    )
    raw_writer.write(b'{"id": "incompleta", "method": "ping", "args": ["ho')
    await raw_writer.drain()
    raw_writer.close()
    await raw_writer.wait_closed()

    result = await client.call("ping", "siguiente")

    assert result == {"pong": "siguiente"}


@pytest.mark.asyncio
async def test_call_timeout_raises_request_timeout(server):
    client = RpcClient(("127.0.0.1", server.port), timeout_s=0.05)
    try:
        with pytest.raises(RequestTimeout):
            await client.call("slow", 0.3)
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_reconnect_after_server_restart(server, handlers):
    port = server.port
    client = RpcClient(("127.0.0.1", port), timeout_s=1.0)
    restarted = RpcServer("127.0.0.1", port, handlers)
    try:
        assert await client.call("ping", "antes") == {"pong": "antes"}

        await server.stop()
        await restarted.start()

        assert await client.call("ping", "después") == {"pong": "después"}
    finally:
        await client.close()
        await restarted.stop()


@pytest.mark.asyncio
async def test_concurrent_calls_are_multiplexed(client):
    results = await asyncio.gather(
        client.call("slow", 0.1),
        client.call("slow", 0.15),
    )

    assert results == [{"slept": 0.1}, {"slept": 0.15}]


@pytest.mark.asyncio
async def test_connect_failure_raises_peer_unavailable():
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind(("127.0.0.1", 0))
        free_port = probe.getsockname()[1]
    finally:
        probe.close()

    client = RpcClient(
        ("127.0.0.1", free_port),
        timeout_s=0.5,
        connect_timeout_s=0.2,
    )
    try:
        with pytest.raises(PeerUnavailable):
            await client.call("ping", "sin-servidor")
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_ephemeral_port_binding():
    rpc_server = RpcServer("127.0.0.1", 0, {})
    try:
        await rpc_server.start()
        assert rpc_server.port > 0
    finally:
        await rpc_server.stop()
