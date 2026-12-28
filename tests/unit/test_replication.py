import asyncio
import json
import socket

import pytest

from common.errors import PlatformError
from common.replication import ReplicatedNode, TermFile, mirror_port
from common.transport import (
    STREAM_LIMIT,
    receive_message,
    send_message,
)


class ToyStore:
    def __init__(self):
        self.rows = {}

    def mutate(self, method, args):
        if method == "set":
            k, v = args
            self.rows[k] = v
            return {"set": k}, {"op": "set", "k": k, "v": v}
        if method == "delete":
            (k,) = args
            self.rows.pop(k, None)
            return {"deleted": k}, {"op": "delete", "k": k}
        raise ValueError(f"mutación desconocida: {method}")

    def apply_transition(self, t):
        if t["op"] == "set":
            self.rows[t["k"]] = t["v"]
        elif t["op"] == "delete":
            self.rows.pop(t["k"], None)

    def snapshot(self):
        return dict(self.rows)

    def restore_snapshot(self, snap):
        self.rows = dict(snap)


async def wait_until(predicate, timeout_s=2.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condición no alcanzada antes del timeout")
        await asyncio.sleep(0.02)


def make_node(
    tmp_path,
    name,
    *,
    index,
    term=0,
    store=None,
    term_path=None,
    write_term=True,
    **overrides,
):
    store = store or ToyStore()
    file_path = term_path if term_path is not None else tmp_path / f"{name}.term"
    if write_term:
        TermFile(str(file_path)).write(term)
    timings = {
        "heartbeat_s": 0.05,
        "dead_after_s": 0.15,
        "promote_after_s": 5.0,
        "mirror_timeout_s": 0.2,
        "dial_retry_s": 0.02,
    }
    timings.update(overrides)
    node = ReplicatedNode(
        name,
        index,
        0,
        0,
        None,
        mutate=store.mutate,
        apply_transition=store.apply_transition,
        snapshot=store.snapshot,
        restore_snapshot=store.restore_snapshot,
        term_path=str(file_path),
        **timings,
    )
    return node, store


def wire_pair(first, second):
    first.peer_mirror_address = ("127.0.0.1", second.mirror_bound_port)
    second.peer_mirror_address = ("127.0.0.1", first.mirror_bound_port)


def pair_ready(primary, standby):
    return (
        primary.role == "primary"
        and standby.role == "standby"
        and primary._peer_link is not None
    )


def test_mirror_port_adds_fixed_offset():
    assert mirror_port(7001) == 7101
    assert mirror_port(7050) == 7150


def test_term_file_read_write_roundtrip(tmp_path):
    term_file = TermFile(str(tmp_path / "nested" / "term.txt"))

    assert term_file.read() == 0

    term_file.write(7)
    assert term_file.read() == 7


def test_term_file_unreadable_returns_zero(tmp_path):
    path = tmp_path / "term.txt"
    path.write_text("no-es-un-entero", encoding="utf-8")
    term_file = TermFile(str(path))

    assert term_file.read() == 0


@pytest.mark.asyncio
async def test_node_starts_as_standby_and_stops_cleanly(tmp_path):
    term_path = tmp_path / "term.txt"
    TermFile(str(term_path)).write(7)
    store = ToyStore()
    node = ReplicatedNode(
        "toy",
        0,
        7001,
        0,
        None,
        mutate=store.mutate,
        apply_transition=store.apply_transition,
        snapshot=store.snapshot,
        restore_snapshot=store.restore_snapshot,
        term_path=str(term_path),
        heartbeat_s=0.05,
        dead_after_s=0.15,
        promote_after_s=0.2,
        mirror_timeout_s=0.2,
        dial_retry_s=0.05,
    )
    tasks_before = {task for task in asyncio.all_tasks() if not task.done()}

    await node.start()
    try:
        assert node.role == "standby"
        assert node.term == 7
        assert node.mirror_bound_port > 0
    finally:
        await node.stop()
        await node.stop()

    tasks_after = {task for task in asyncio.all_tasks() if not task.done()}
    assert tasks_after <= tasks_before


@pytest.mark.asyncio
async def test_handshake_higher_term_dialer_becomes_primary(tmp_path):
    low, _ = make_node(tmp_path, "low", index=0, term=1)
    high, _ = make_node(tmp_path, "high", index=1, term=3)
    await low.start()
    await high.start()
    try:
        wire_pair(low, high)
        await wait_until(
            lambda: high.role == "primary"
            and low.role == "standby"
            and low.term == 3
        )
    finally:
        await low.stop()
        await high.stop()


@pytest.mark.asyncio
async def test_handshake_lower_term_dialer_receives_snapshot(tmp_path):
    initial = ToyStore()
    initial.rows = {"clave": "valor"}
    high, _ = make_node(tmp_path, "high", index=0, term=5, store=initial)
    low, low_store = make_node(tmp_path, "low", index=1, term=2)
    await low.start()
    await high.start()
    try:
        wire_pair(low, high)
        await wait_until(
            lambda: high.role == "primary"
            and low.role == "standby"
            and low_store.rows == {"clave": "valor"}
            and low.term == 5
        )
    finally:
        await low.stop()
        await high.stop()


@pytest.mark.asyncio
async def test_equal_terms_lower_index_dialer_wins(tmp_path):
    dialer, _ = make_node(tmp_path, "dialer", index=0, term=5)
    listener, _ = make_node(tmp_path, "listener", index=1, term=5)
    await dialer.start()
    await listener.start()
    try:
        dialer.peer_mirror_address = ("127.0.0.1", listener.mirror_bound_port)
        await wait_until(
            lambda: dialer.role == "primary" and listener.role == "standby"
        )
    finally:
        await dialer.stop()
        await listener.stop()


@pytest.mark.asyncio
async def test_equal_terms_higher_index_dialer_loses(tmp_path):
    listener_store = ToyStore()
    listener_store.rows = {"x": 1}
    listener, _ = make_node(
        tmp_path, "listener", index=0, term=5, store=listener_store
    )
    dialer, dialer_store = make_node(tmp_path, "dialer", index=1, term=5)
    await dialer.start()
    await listener.start()
    try:
        dialer.peer_mirror_address = ("127.0.0.1", listener.mirror_bound_port)
        await wait_until(
            lambda: listener.role == "primary"
            and dialer.role == "standby"
            and dialer_store.rows == {"x": 1}
        )
    finally:
        await dialer.stop()
        await listener.stop()


@pytest.mark.asyncio
async def test_full_pair_converges_with_lower_index_primary(tmp_path):
    first, _ = make_node(
        tmp_path, "first", index=0, term=0, dead_after_s=5.0, promote_after_s=5.0
    )
    second, _ = make_node(
        tmp_path, "second", index=1, term=0, dead_after_s=5.0, promote_after_s=5.0
    )
    await first.start()
    await second.start()
    try:
        wire_pair(first, second)
        await wait_until(
            lambda: first.role == "primary" and second.role == "standby"
        )
    finally:
        await first.stop()
        await second.stop()


@pytest.mark.asyncio
async def test_standby_applies_stream_and_rejects_old_term(tmp_path, capsys):
    loop = asyncio.get_running_loop()
    finished = loop.create_future()

    async def fake_primary(reader, writer):
        try:
            if finished.done():
                return
            join = await receive_message(reader)
            assert join["msg"] == "JOIN"
            await send_message(
                writer,
                {"msg": "WELCOME", "term": 5, "snapshot": {"a": 1}},
            )
            await send_message(
                writer,
                {
                    "msg": "MUTATION",
                    "term": 5,
                    "transition": {"op": "set", "k": "b", "v": 2},
                },
            )
            ack = await receive_message(reader)
            await send_message(writer, {"msg": "HEARTBEAT", "term": 6})
            await send_message(
                writer,
                {
                    "msg": "MUTATION",
                    "term": 5,
                    "transition": {"op": "delete", "k": "a"},
                },
            )
            reject = await receive_message(reader)
            finished.set_result((ack, reject))
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(
        fake_primary, "127.0.0.1", 0, limit=STREAM_LIMIT
    )
    port = server.sockets[0].getsockname()[1]
    node, store = make_node(tmp_path, "standby", index=1, term=2)
    node.peer_mirror_address = ("127.0.0.1", port)
    await node.start()
    try:
        ack, reject = await asyncio.wait_for(finished, timeout=2.0)
        await wait_until(lambda: node.term == 6)

        assert ack == {"msg": "APPLY_ACK", "term": 5}
        assert reject == {"msg": "REJECT", "term": 6}
        assert store.rows == {"a": 1, "b": 2}
        assert TermFile(str(tmp_path / "standby.term")).read() == 6
        assert node.role == "standby"
        output = capsys.readouterr().out
        assert "SNAPSHOT_APPLIED" in output
        assert "MIRROR_REJECTED" in output
    finally:
        await node.stop()
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_failed_dials_promote_after_promote_window(tmp_path):
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind(("127.0.0.1", 0))
        free_port = probe.getsockname()[1]
    finally:
        probe.close()

    node, _ = make_node(
        tmp_path,
        "solo",
        index=1,
        term=0,
        promote_after_s=0.15,
        dial_retry_s=0.02,
    )
    node.peer_mirror_address = ("127.0.0.1", free_port)
    await node.start()
    try:
        await wait_until(lambda: node.role == "primary" and node.term == 1)
        assert TermFile(str(tmp_path / "solo.term")).read() == 1
    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_ack_implies_replicated(tmp_path):
    primary, primary_store = make_node(tmp_path, "primary", index=0)
    standby, standby_store = make_node(tmp_path, "standby", index=1)
    await primary.start()
    await standby.start()
    try:
        wire_pair(primary, standby)
        await wait_until(lambda: pair_ready(primary, standby))

        result = await primary.apply_mutation("set", ["k", "v"])
        assert result == {"set": "k"}
        assert primary_store.rows == {"k": "v"}
        assert standby_store.rows == {"k": "v"}

        deleted = await primary.apply_mutation("delete", ["k"])
        assert deleted == {"deleted": "k"}
        assert primary_store.rows == {}
        assert standby_store.rows == {}
    finally:
        await primary.stop()
        await standby.stop()


@pytest.mark.asyncio
async def test_demote_on_standby_death(tmp_path, capsys):
    primary, primary_store = make_node(tmp_path, "primary", index=0)
    standby, _ = make_node(tmp_path, "standby", index=1)
    await primary.start()
    await standby.start()
    try:
        wire_pair(primary, standby)
        await wait_until(lambda: pair_ready(primary, standby))
        capsys.readouterr()

        await standby.stop()
        await wait_until(lambda: primary.role == "standby")

        with pytest.raises(PlatformError) as exc_info:
            await primary.apply_mutation("set", ["k", "v"])

        assert exc_info.value.code == "UNAVAILABLE"
        assert primary_store.rows == {}
        assert primary.role == "standby"
        output = capsys.readouterr().out
        assert '"event": "DEMOTED"' in output
        assert '"reason": "disconnect"' in output
    finally:
        await primary.stop()
        await standby.stop()


@pytest.mark.asyncio
async def test_heartbeat_keeps_idle_stream_alive(tmp_path, capsys):
    primary, _ = make_node(
        tmp_path,
        "primary",
        index=0,
        heartbeat_s=0.05,
        dead_after_s=0.15,
        promote_after_s=0.25,
    )
    standby, _ = make_node(
        tmp_path,
        "standby",
        index=1,
        heartbeat_s=0.05,
        dead_after_s=0.15,
        promote_after_s=0.25,
    )
    await primary.start()
    await standby.start()
    try:
        wire_pair(primary, standby)
        await wait_until(lambda: pair_ready(primary, standby))
        capsys.readouterr()

        loop = asyncio.get_running_loop()
        started = loop.time()
        await wait_until(
            lambda: loop.time() - started >= 0.4
            and primary.role == "primary"
            and standby.role == "standby"
        )
        output = capsys.readouterr().out
        assert '"event": "DEMOTED"' not in output
        assert '"event": "ROLE_CHANGED"' not in output
        assert primary.term == 0
        assert standby.term == 0
    finally:
        await primary.stop()
        await standby.stop()


@pytest.mark.asyncio
async def test_apply_mutation_unavailable_without_standby(tmp_path):
    standby, standby_store = make_node(tmp_path, "standby", index=1)
    await standby.start()
    try:
        with pytest.raises(PlatformError) as exc_info:
            await standby.apply_mutation("set", ["k", "v"])
        assert exc_info.value.code == "UNAVAILABLE"
        assert standby_store.rows == {}
    finally:
        await standby.stop()

    lonely, lonely_store = make_node(
        tmp_path, "lonely", index=0, promote_after_s=0.1, dial_retry_s=0.02
    )
    await lonely.start()
    try:
        await wait_until(lambda: lonely.role == "primary")
        with pytest.raises(PlatformError) as exc_info:
            await lonely.apply_mutation("set", ["k", "v"])
        assert exc_info.value.code == "UNAVAILABLE"
        assert lonely_store.rows == {}
        assert lonely.role == "primary"
    finally:
        await lonely.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "expected_reason"),
    [("timeout", "timeout"), ("reject", "reject"), ("bad_ack", "reject")],
)
async def test_mirror_failure_demotes_primary(
    tmp_path, capsys, mode, expected_reason
):
    node, store = make_node(
        tmp_path,
        f"node-{mode}",
        index=0,
        heartbeat_s=5.0,
        mirror_timeout_s=0.15,
        promote_after_s=5.0,
    )
    await node.start()
    writer = None
    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", node.mirror_bound_port, limit=STREAM_LIMIT
        )
        await send_message(writer, {"msg": "JOIN", "term": 0, "index": 1})
        welcome = await receive_message(reader)
        assert welcome["msg"] == "WELCOME"
        await wait_until(lambda: node.role == "primary")
        capsys.readouterr()

        mutation_task = asyncio.create_task(
            node.apply_mutation("set", ["a", 1])
        )
        mutation = await asyncio.wait_for(
            receive_message(reader), timeout=1.0
        )
        assert mutation == {
            "msg": "MUTATION",
            "term": 0,
            "transition": {"op": "set", "k": "a", "v": 1},
        }
        if mode == "reject":
            await send_message(writer, {"msg": "REJECT", "term": 3})
        elif mode == "bad_ack":
            await send_message(writer, {"msg": "APPLY_ACK", "term": 1})

        with pytest.raises(PlatformError) as exc_info:
            await asyncio.wait_for(mutation_task, timeout=1.0)

        assert exc_info.value.code == "UNAVAILABLE"
        assert exc_info.value.details == (
            "primario degradado; la réplica promovida atiende las escrituras"
        )
        assert node.role == "standby"
        assert store.rows == {"a": 1}
        output = capsys.readouterr().out
        assert '"event": "DEMOTED"' in output
        assert f'"reason": "{expected_reason}"' in output
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
        await node.stop()


@pytest.mark.asyncio
async def test_concurrent_mutations_serialized(tmp_path):
    primary, primary_store = make_node(tmp_path, "primary", index=0)
    standby, standby_store = make_node(tmp_path, "standby", index=1)
    await primary.start()
    await standby.start()
    try:
        wire_pair(primary, standby)
        await wait_until(lambda: pair_ready(primary, standby))

        results = await asyncio.gather(
            primary.apply_mutation("set", ["a", 1]),
            primary.apply_mutation("set", ["b", 2]),
            primary.apply_mutation("delete", ["a"]),
        )
        assert results == [{"set": "a"}, {"set": "b"}, {"deleted": "a"}]
        assert primary_store.rows == {"b": 2}
        assert standby_store.rows == {"b": 2}
    finally:
        await primary.stop()
        await standby.stop()


@pytest.mark.asyncio
async def test_full_lifecycle_failover_and_rejoin(tmp_path, capsys):
    timings = {
        "heartbeat_s": 0.05,
        "dead_after_s": 0.15,
        "promote_after_s": 0.2,
        "mirror_timeout_s": 0.2,
        "dial_retry_s": 0.05,
    }
    a, a_store = make_node(tmp_path, "A", index=0, **timings)
    b, b_store = make_node(tmp_path, "B", index=1, **timings)
    a_term_path = tmp_path / "A.term"
    b_term_path = tmp_path / "B.term"
    c = None
    await a.start()
    await b.start()
    try:
        wire_pair(a, b)
        await wait_until(lambda: pair_ready(a, b))

        assert await a.apply_mutation("set", ["x", 1]) == {"set": "x"}
        assert await a.apply_mutation("set", ["y", 2]) == {"set": "y"}
        assert await a.apply_mutation("delete", ["x"]) == {"deleted": "x"}
        assert a_store.rows == b_store.rows == {"y": 2}

        await a.stop()
        await wait_until(lambda: b.role == "primary" and b.term == 1)
        assert TermFile(str(b_term_path)).read() == 1

        with pytest.raises(PlatformError) as exc_info:
            await b.apply_mutation("set", ["blocked", 1])
        assert exc_info.value.code == "UNAVAILABLE"
        assert b_store.rows == {"y": 2}

        assert TermFile(str(a_term_path)).read() == 0
        c, c_store = make_node(
            tmp_path,
            "C",
            index=0,
            store=ToyStore(),
            term_path=str(a_term_path),
            write_term=False,
            **timings,
        )
        c.peer_mirror_address = ("127.0.0.1", b.mirror_bound_port)
        await c.start()
        b.peer_mirror_address = ("127.0.0.1", c.mirror_bound_port)

        await wait_until(
            lambda: c_store.rows == {"y": 2}
            and c.term == 1
            and c.role == "standby"
            and pair_ready(b, c)
        )
        assert TermFile(str(a_term_path)).read() == 1

        assert await b.apply_mutation("set", ["z", 3]) == {"set": "z"}
        assert b_store.rows == c_store.rows == {"y": 2, "z": 3}
        assert b.term == 1
        assert TermFile(str(b_term_path)).read() == 1
        assert b.role == "primary"
        assert c.role == "standby"
        assert c.term == 1

        records = {}
        for line in capsys.readouterr().out.splitlines():
            if not line.strip():
                continue
            record = json.loads(line)
            records.setdefault(record["actor"], []).append(record)

        a_events = records["A"]
        assert [e["event"] for e in a_events] == [
            "ROLE_CHANGED",
            "PROMOTED",
            "PEER_JOINED",
            "SNAPSHOT_SENT",
        ]
        assert a_events[0]["role"] == "primary"
        assert a_events[0]["term"] == 0
        assert a_events[1]["term"] == 0
        assert a_events[2]["index"] == 1

        b_events = records["B"]
        assert [e["event"] for e in b_events] == [
            "SNAPSHOT_APPLIED",
            "ROLE_CHANGED",
            "PROMOTED",
            "PEER_JOINED",
            "SNAPSHOT_SENT",
        ]
        assert b_events[0]["term"] == 0
        assert b_events[1]["role"] == "primary"
        assert b_events[1]["term"] == 1
        assert b_events[2]["term"] == 1
        assert b_events[3]["index"] == 0

        c_events = records["C"]
        assert [e["event"] for e in c_events] == ["SNAPSHOT_APPLIED"]
        assert c_events[0]["term"] == 1
    finally:
        await a.stop()
        await b.stop()
        if c is not None:
            await c.stop()


@pytest.mark.asyncio
async def test_term_persists_across_restart(tmp_path):
    term_path = tmp_path / "restart.term"
    first, _ = make_node(
        tmp_path,
        "restart",
        index=0,
        term=3,
        promote_after_s=0.1,
        dial_retry_s=0.02,
    )
    await first.start()
    try:
        await wait_until(lambda: first.role == "primary" and first.term == 4)
        assert TermFile(str(term_path)).read() == 4
    finally:
        await first.stop()

    second, _ = make_node(
        tmp_path,
        "restart",
        index=0,
        term_path=str(term_path),
        write_term=False,
        promote_after_s=5.0,
    )
    await second.start()
    try:
        assert second.role == "standby"
        assert second.term == 4
        assert TermFile(str(term_path)).read() == 4
    finally:
        await second.stop()


@pytest.mark.asyncio
async def test_standby_persists_seen_term(tmp_path):
    loop = asyncio.get_running_loop()
    served = loop.create_future()

    async def fake_primary(reader, writer):
        try:
            join = await receive_message(reader)
            assert join["msg"] == "JOIN"
            await send_message(
                writer,
                {"msg": "WELCOME", "term": 2, "snapshot": {"v": 1}},
            )
            await send_message(writer, {"msg": "HEARTBEAT", "term": 6})
            await receive_message(reader)
        except Exception:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            if not served.done():
                served.set_result(None)

    server = await asyncio.start_server(
        fake_primary, "127.0.0.1", 0, limit=STREAM_LIMIT
    )
    port = server.sockets[0].getsockname()[1]
    standby, _ = make_node(tmp_path, "B", index=1, term=0)
    standby.peer_mirror_address = ("127.0.0.1", port)
    await standby.start()
    try:
        await wait_until(lambda: standby.term == 6)
        assert TermFile(str(tmp_path / "B.term")).read() == 6
    finally:
        await standby.stop()
        server.close()
        await server.wait_closed()
        await asyncio.wait_for(served, timeout=2.0)

    first, _ = make_node(tmp_path, "A", index=0, term=0, promote_after_s=5.0)
    second, _ = make_node(
        tmp_path,
        "B",
        index=1,
        term_path=str(tmp_path / "B.term"),
        write_term=False,
        promote_after_s=5.0,
    )
    await first.start()
    await second.start()
    try:
        assert second.term == 6
        wire_pair(first, second)
        await wait_until(lambda: pair_ready(second, first))

        assert second.role == "primary"
        assert second.term == 6
        assert first.role == "standby"
        assert first.term == 6
        assert TermFile(str(tmp_path / "B.term")).read() == 6
        assert TermFile(str(tmp_path / "A.term")).read() == 6
    finally:
        await first.stop()
        await second.stop()


@pytest.mark.asyncio
async def test_equal_terms_tiebreak_by_index(tmp_path):
    first, _ = make_node(tmp_path, "first", index=0, term=5)
    second, _ = make_node(tmp_path, "second", index=1, term=5)
    await first.start()
    await second.start()
    try:
        wire_pair(first, second)
        await wait_until(lambda: pair_ready(first, second))

        assert first.role == "primary"
        assert second.role == "standby"
        assert first.term == 5
        assert second.term == 5
        assert TermFile(str(tmp_path / "first.term")).read() == 5
        assert TermFile(str(tmp_path / "second.term")).read() == 5
    finally:
        await first.stop()
        await second.stop()


@pytest.mark.asyncio
async def test_reads_from_replica_store(tmp_path):
    primary, primary_store = make_node(tmp_path, "primary", index=0)
    standby, replica_store = make_node(tmp_path, "standby", index=1)
    await primary.start()
    await standby.start()
    try:
        wire_pair(primary, standby)
        await wait_until(lambda: pair_ready(primary, standby))
        assert replica_store.rows == {}

        await primary.apply_mutation("set", ["a", 1])
        assert replica_store.rows == {"a": 1}

        await primary.apply_mutation("set", ["b", 2])
        assert replica_store.rows == {"a": 1, "b": 2}

        await primary.apply_mutation("delete", ["a"])
        assert replica_store.rows == {"b": 2}
        assert replica_store.rows == primary_store.rows
        assert pair_ready(primary, standby)
    finally:
        await primary.stop()
        await standby.stop()


@pytest.mark.asyncio
async def test_peer_never_joins_stays_standby(tmp_path):
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind(("127.0.0.1", 0))
        unused_port = probe.getsockname()[1]
    finally:
        probe.close()

    node, store = make_node(
        tmp_path,
        "solo",
        index=0,
        term=0,
        promote_after_s=0.2,
        dial_retry_s=0.02,
    )
    node.peer_mirror_address = ("127.0.0.1", unused_port)
    loop = asyncio.get_running_loop()
    started = loop.time()
    await node.start()
    peer = None
    try:
        assert node.role == "standby"
        assert node.term == 0

        await wait_until(lambda: node.role == "primary" and node.term == 1)
        assert loop.time() - started >= 0.15
        assert TermFile(str(tmp_path / "solo.term")).read() == 1

        with pytest.raises(PlatformError) as exc_info:
            await node.apply_mutation("set", ["k", "v"])
        assert exc_info.value.code == "UNAVAILABLE"
        assert store.rows == {}
        assert node.role == "primary"

        peer, peer_store = make_node(tmp_path, "peer", index=1, term=0)
        peer.peer_mirror_address = ("127.0.0.1", node.mirror_bound_port)
        await peer.start()
        node.peer_mirror_address = ("127.0.0.1", peer.mirror_bound_port)
        await wait_until(lambda: pair_ready(node, peer))

        assert await node.apply_mutation("set", ["k", "v"]) == {"set": "k"}
        assert store.rows == peer_store.rows == {"k": "v"}
        assert node.term == 1
        assert peer.term == 1
    finally:
        await node.stop()
        if peer is not None:
            await peer.stop()
