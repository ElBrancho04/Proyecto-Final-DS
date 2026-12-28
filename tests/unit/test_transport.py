import asyncio
import socket

import pytest
import pytest_asyncio

from common.errors import PlatformError
from common.transport import (
    STREAM_LIMIT,
    FailoverRpcClient,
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


def _unused_address() -> tuple[str, int]:
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind(("127.0.0.1", 0))
        return ("127.0.0.1", probe.getsockname()[1])
    finally:
        probe.close()


@pytest.mark.asyncio
async def test_failover_client_skips_dead_address():
    live = RpcServer("127.0.0.1", 0, {"ping": _ping})
    await live.start()
    client = FailoverRpcClient(
        [_unused_address(), ("127.0.0.1", live.port)],
        timeout_s=1.0,
        connect_timeout_s=0.2,
    )
    try:
        assert await client.call("ping", "hola") == {"pong": "hola"}
    finally:
        await client.close()
        await live.stop()


@pytest.mark.asyncio
async def test_failover_client_switches_on_unavailable_without_repeating():
    calls = {"unavailable": 0, "live": 0}

    async def unavailable(value=None):
        calls["unavailable"] += 1
        raise PlatformError("UNAVAILABLE", "sin primacía")

    async def live_ping(value):
        calls["live"] += 1
        return {"pong": value}

    unavailable_server = RpcServer("127.0.0.1", 0, {"ping": unavailable})
    live_server = RpcServer("127.0.0.1", 0, {"ping": live_ping})
    await unavailable_server.start()
    await live_server.start()
    client = FailoverRpcClient(
        [
            ("127.0.0.1", unavailable_server.port),
            ("127.0.0.1", live_server.port),
        ],
        timeout_s=1.0,
        connect_timeout_s=0.2,
    )
    try:
        assert await client.call("ping", "ok") == {"pong": "ok"}
        assert calls == {"unavailable": 1, "live": 1}
    finally:
        await client.close()
        await unavailable_server.stop()
        await live_server.stop()


@pytest.mark.asyncio
async def test_failover_client_does_not_failover_on_auth_error():
    calls = {"first": 0, "second": 0}

    async def reject(value=None):
        calls["first"] += 1
        raise PlatformError("AUTH_ERROR", "token inválido")

    async def accept(value):
        calls["second"] += 1
        return {"pong": value}

    first_server = RpcServer("127.0.0.1", 0, {"ping": reject})
    second_server = RpcServer("127.0.0.1", 0, {"ping": accept})
    await first_server.start()
    await second_server.start()
    client = FailoverRpcClient(
        [
            ("127.0.0.1", first_server.port),
            ("127.0.0.1", second_server.port),
        ],
        timeout_s=1.0,
        connect_timeout_s=0.2,
    )
    try:
        with pytest.raises(PlatformError) as exc:
            await client.call("ping", "x")
        assert exc.value.code == "AUTH_ERROR"
        assert calls == {"first": 1, "second": 0}
    finally:
        await client.close()
        await first_server.stop()
        await second_server.stop()


@pytest.mark.asyncio
async def test_failover_client_exhaustion_raises_request_failed():
    calls = []

    async def unavailable():
        calls.append("intento")
        raise PlatformError("UNAVAILABLE", "sin primacía")

    first = RpcServer("127.0.0.1", 0, {"ping": unavailable})
    second = RpcServer("127.0.0.1", 0, {"ping": unavailable})
    await first.start()
    await second.start()
    client = FailoverRpcClient(
        [("127.0.0.1", first.port), ("127.0.0.1", second.port)],
        timeout_s=1.0,
        connect_timeout_s=0.2,
    )
    try:
        with pytest.raises(PlatformError) as exc:
            await client.call("ping")
        assert exc.value.code == "REQUEST_FAILED"
        assert "Sin respuesta de ninguna réplica" in exc.value.details
        assert isinstance(exc.value.__cause__, PlatformError)
        assert exc.value.__cause__.code == "UNAVAILABLE"
        assert len(calls) == 2
    finally:
        await client.close()
        await first.stop()
        await second.stop()


@pytest.mark.asyncio
async def test_failover_client_rotates_between_live_servers():
    calls = {"a": 0, "b": 0}

    async def handler_a(value):
        calls["a"] += 1
        return {"server": "a", "value": value}

    async def handler_b(value):
        calls["b"] += 1
        return {"server": "b", "value": value}

    server_a = RpcServer("127.0.0.1", 0, {"ping": handler_a})
    server_b = RpcServer("127.0.0.1", 0, {"ping": handler_b})
    await server_a.start()
    await server_b.start()
    client = FailoverRpcClient(
        [("127.0.0.1", server_a.port), ("127.0.0.1", server_b.port)],
        timeout_s=1.0,
        connect_timeout_s=0.2,
    )
    try:
        first = await client.call("ping", 1)
        second = await client.call("ping", 2)
        assert first == {"server": "a", "value": 1}
        assert second == {"server": "b", "value": 2}
        assert calls == {"a": 1, "b": 1}
    finally:
        await client.close()
        await server_a.stop()
        await server_b.stop()
