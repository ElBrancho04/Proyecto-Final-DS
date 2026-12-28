"""Mecanismo genérico de replicación primario-standby."""
import asyncio
import os
import tempfile
from pathlib import Path
from typing import Any, Callable

from common.errors import PlatformError
from common.logging import log_event
from common.transport import (
    STREAM_LIMIT,
    PeerDisconnected,
    ProtocolViolation,
    StreamClient,
    TransportError,
    receive_message,
    send_message,
)


def mirror_port(main_port: int) -> int:
    """Retorna el puerto mirror correspondiente a un puerto principal."""
    return main_port + 100


class TermFile:
    """Persistencia atómica del término de primacía."""

    def __init__(self, path: str) -> None:
        self._path = Path(path)

    def read(self) -> int:
        """Lee el término persistido; devuelve 0 si no existe o es ilegible."""
        try:
            return int(self._path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return 0

    def write(self, term: int) -> None:
        """Escribe el término de forma atómica mediante archivo temporal y rename."""
        parent = self._path.parent
        parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{self._path.name}.", suffix=".tmp", dir=parent
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(f"{term}\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self._path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise


def _join_decision(
    my_term: int,
    my_index: int,
    client_term: int,
    client_index: int,
) -> str:
    """Decide el rol del listener ante un JOIN según término e índice."""
    if client_term > my_term:
        return "yield"
    if client_term < my_term:
        return "welcome"
    if client_index < my_index:
        return "yield"
    return "welcome"


_DEGRADED_DETAILS = (
    "primario degradado; la réplica promovida atiende las escrituras"
)


class _MirrorFailed(Exception):
    """Fallo interno del mirror con el motivo de degradación."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class _PrimaryLink:
    """Conexión persistente aceptada por el primario para su standby."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        peer_index: int,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.peer_index = peer_index
        self.write_lock = asyncio.Lock()
        self.ack_future: asyncio.Future[dict] | None = None
        self.heartbeat_task: asyncio.Task[None] | None = None
        self.last_write_at = asyncio.get_running_loop().time()


class ReplicatedNode:
    """Nodo replicado primario-standby con conexión mirror TCP."""

    def __init__(
        self,
        service: str,
        index: int,
        main_port: int,
        mirror_port: int,
        peer_mirror_address: tuple[str, int] | None,
        *,
        mutate: Callable[[str, list], tuple[Any, dict]],
        apply_transition: Callable[[dict], None],
        snapshot: Callable[[], dict],
        restore_snapshot: Callable[[dict], None],
        term_path: str,
        heartbeat_s: float = 1.0,
        dead_after_s: float = 3.0,
        promote_after_s: float = 3.0,
        mirror_timeout_s: float = 2.0,
        dial_retry_s: float = 0.25,
    ) -> None:
        self._service = service
        self._index = index
        self._main_port = main_port
        self._mirror_port = mirror_port
        self.peer_mirror_address = peer_mirror_address
        self._mutate = mutate
        self._apply_transition = apply_transition
        self._snapshot = snapshot
        self._restore_snapshot = restore_snapshot
        self._term_file = TermFile(term_path)
        self._heartbeat_s = heartbeat_s
        self._dead_after_s = dead_after_s
        self._promote_after_s = promote_after_s
        self._mirror_timeout_s = mirror_timeout_s
        self._dial_retry_s = dial_retry_s

        self._role = "standby"
        self._term = 0
        self._last_seen_term = 0
        self._promote_deadline: float | None = None
        self._mirror_bound_port = 0
        self._server: asyncio.AbstractServer | None = None
        self._dial_task: asyncio.Task[None] | None = None
        self._wake_event = asyncio.Event()
        self._peer_link: _PrimaryLink | None = None
        self._mutation_lock = asyncio.Lock()
        self._connections: set[asyncio.StreamWriter] = set()
        self._connection_tasks: set[asyncio.Task[None]] = set()

    @property
    def role(self) -> str:
        """Rol actual del nodo: standby o primary."""
        return self._role

    @property
    def term(self) -> int:
        """Término de primacía actual."""
        return self._term

    @property
    def mirror_bound_port(self) -> int:
        """Puerto real del listener mirror."""
        return self._mirror_bound_port

    async def start(self) -> None:
        """Carga el término, levanta el listener mirror y arranca el dial loop."""
        if self._server is not None:
            return
        self._term = self._term_file.read()
        self._last_seen_term = self._term
        self._role = "standby"
        self._wake_event.clear()
        self._peer_link = None
        self._promote_deadline = (
            asyncio.get_running_loop().time() + self._promote_after_s
        )
        self._server = await asyncio.start_server(
            self._track_connection,
            "0.0.0.0",
            self._mirror_port,
            limit=STREAM_LIMIT,
        )
        if self._server.sockets:
            self._mirror_bound_port = int(self._server.sockets[0].getsockname()[1])
        self._dial_task = asyncio.create_task(
            self._dial_loop(),
            name=f"replication-dial-{self._service}-{self._index}",
        )

    async def stop(self) -> None:
        """Detiene listener, tareas internas y conexiones de forma idempotente."""
        server, self._server = self._server, None
        if server is not None:
            server.close()

        link, self._peer_link = self._peer_link, None
        if link is not None:
            self._invalidate_link(link, "disconnect")

        tasks = set(self._connection_tasks)
        if self._dial_task is not None:
            tasks.add(self._dial_task)
            self._dial_task = None
        for task in tasks:
            task.cancel()
        for writer in list(self._connections):
            writer.close()

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if server is not None:
            await server.wait_closed()

        self._promote_deadline = None
        self._wake_event.clear()
        self._connections.clear()
        self._connection_tasks.clear()
        self._mirror_bound_port = 0

    def _track_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._connections.add(writer)
        task = asyncio.create_task(
            self._handle_connection(reader, writer),
            name=f"replication-conn-{self._service}-{self._index}",
        )
        self._connection_tasks.add(task)

        def _on_done(done: asyncio.Task[None]) -> None:
            self._connection_tasks.discard(done)
            self._connections.discard(writer)

        task.add_done_callback(_on_done)

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Recibe el JOIN inicial y responde WELCOME o YIELD."""
        link: _PrimaryLink | None = None
        try:
            try:
                join = await receive_message(reader)
            except (PeerDisconnected, ProtocolViolation, OSError):
                return

            if join.get("msg") != "JOIN":
                return
            client_term = join.get("term")
            client_index = join.get("index")
            if (
                isinstance(client_term, bool)
                or not isinstance(client_term, int)
                or isinstance(client_index, bool)
                or not isinstance(client_index, int)
            ):
                return

            decision = _join_decision(
                self._term, self._index, client_term, client_index
            )
            if decision == "yield":
                try:
                    await send_message(writer, {"msg": "YIELD"})
                except (TransportError, OSError):
                    return
                if self._role == "primary":
                    self._demote("yield")
                else:
                    self._wake_event.set()
                return

            try:
                await send_message(
                    writer,
                    {
                        "msg": "WELCOME",
                        "term": self._term,
                        "snapshot": self._snapshot(),
                    },
                )
            except (TransportError, OSError):
                return

            link = _PrimaryLink(reader, writer, client_index)
            self._install_peer_link(link)
            self._become_primary()
            self._start_heartbeat(link)
            log_event("PEER_JOINED", self._service, index=client_index)
            log_event("SNAPSHOT_SENT", self._service)
            await self._serve_primary_link(link)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            if link is not None:
                if self._peer_link is link and self._role == "primary":
                    self._demote_for_link(link, "disconnect")
                else:
                    self._invalidate_link(link, "disconnect")
                heartbeat = link.heartbeat_task
                if heartbeat is not None:
                    await asyncio.gather(heartbeat, return_exceptions=True)
            self._connections.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def _install_peer_link(self, link: _PrimaryLink) -> None:
        previous, self._peer_link = self._peer_link, link
        if previous is not None and previous is not link:
            self._invalidate_link(previous, "disconnect")

    def _invalidate_link(self, link: _PrimaryLink, reason: str) -> None:
        """Cancela heartbeat, falla el ack pendiente y cierra el enlace."""
        current = asyncio.current_task()
        heartbeat = link.heartbeat_task
        if (
            heartbeat is not None
            and heartbeat is not current
            and not heartbeat.done()
        ):
            heartbeat.cancel()
        future, link.ack_future = link.ack_future, None
        if future is not None and not future.done():
            future.set_exception(_MirrorFailed(reason))
        link.writer.close()

    def _start_heartbeat(self, link: _PrimaryLink) -> None:
        if link.heartbeat_task is not None:
            return
        link.heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(link),
            name=f"replication-heartbeat-{self._service}-{self._index}",
        )

    async def _heartbeat_loop(self, link: _PrimaryLink) -> None:
        """Envía HEARTBEAT periódicos mientras el enlace siga activo."""
        try:
            while self._role == "primary" and self._peer_link is link:
                await asyncio.sleep(self._heartbeat_s)
                if self._role != "primary" or self._peer_link is not link:
                    return
                loop = asyncio.get_running_loop()
                if loop.time() - link.last_write_at < self._heartbeat_s:
                    continue
                try:
                    async with link.write_lock:
                        if self._role != "primary" or self._peer_link is not link:
                            return
                        await send_message(
                            link.writer,
                            {"msg": "HEARTBEAT", "term": self._term},
                        )
                        link.last_write_at = loop.time()
                except (TransportError, OSError):
                    self._demote_for_link(link, "disconnect")
                    return
        except asyncio.CancelledError:
            raise

    async def _serve_primary_link(self, link: _PrimaryLink) -> None:
        """Procesa APPLY_ACK/REJECT y degrada ante el primer fallo del mirror."""
        while self._role == "primary" and self._peer_link is link:
            try:
                message = await receive_message(link.reader)
            except (PeerDisconnected, OSError):
                self._demote_for_link(link, "disconnect")
                return
            except ProtocolViolation:
                self._demote_for_link(link, "reject")
                return

            if self._role != "primary" or self._peer_link is not link:
                return

            msg = message.get("msg")
            term = message.get("term")
            if isinstance(term, bool) or not isinstance(term, int):
                self._demote_for_link(link, "reject")
                return
            if msg == "APPLY_ACK":
                if term != self._term:
                    self._demote_for_link(link, "reject")
                    return
                future = link.ack_future
                if future is not None and not future.done():
                    link.ack_future = None
                    future.set_result(message)
            elif msg == "REJECT":
                self._demote_for_link(link, "reject")
                return
            else:
                self._demote_for_link(link, "reject")
                return

    def _become_primary(self) -> None:
        if self._role == "primary":
            return
        self._role = "primary"
        self._clear_promote_deadline()
        log_event("ROLE_CHANGED", self._service, role="primary", term=self._term)
        log_event("PROMOTED", self._service, term=self._term)
        self._wake_event.set()

    def _demote_for_link(self, link: _PrimaryLink, reason: str) -> None:
        if self._role != "primary" or self._peer_link is not link:
            return
        self._demote(reason)

    def _demote(self, reason: str) -> None:
        if self._role != "primary":
            return
        self._role = "standby"
        previous, self._peer_link = self._peer_link, None
        if previous is not None:
            self._invalidate_link(previous, reason)
        log_event("ROLE_CHANGED", self._service, role="standby", term=self._term)
        log_event("DEMOTED", self._service, reason=reason)
        self._arm_promote_deadline()
        self._wake_event.set()

    async def apply_mutation(self, method: str, args: list) -> Any:
        """Aplica localmente una mutación y espera su ACK de replicación."""
        async with self._mutation_lock:
            link = self._peer_link
            if (
                self._role != "primary"
                or link is None
                or link.writer.is_closing()
            ):
                raise PlatformError(
                    "UNAVAILABLE", "sin primacía o sin standby conectado"
                )

            result, transition = self._mutate(method, args)
            loop = asyncio.get_running_loop()
            ack_future: asyncio.Future[dict] = loop.create_future()
            link.ack_future = ack_future
            term = self._term
            try:
                try:
                    async with link.write_lock:
                        await send_message(
                            link.writer,
                            {
                                "msg": "MUTATION",
                                "term": term,
                                "transition": transition,
                            },
                        )
                        link.last_write_at = loop.time()
                    ack = await asyncio.wait_for(
                        ack_future, timeout=self._mirror_timeout_s
                    )
                except asyncio.TimeoutError:
                    self._demote_for_link(link, "timeout")
                    raise PlatformError(
                        "UNAVAILABLE", _DEGRADED_DETAILS
                    ) from None
                except _MirrorFailed as exc:
                    self._demote_for_link(link, exc.reason)
                    raise PlatformError(
                        "UNAVAILABLE", _DEGRADED_DETAILS
                    ) from None
                except (TransportError, OSError):
                    self._demote_for_link(link, "disconnect")
                    raise PlatformError(
                        "UNAVAILABLE", _DEGRADED_DETAILS
                    ) from None
            finally:
                if link.ack_future is ack_future:
                    link.ack_future = None
                if not ack_future.done():
                    ack_future.cancel()
                elif not ack_future.cancelled():
                    ack_future.exception()

            if ack.get("term") != term:
                self._demote_for_link(link, "reject")
                raise PlatformError("UNAVAILABLE", _DEGRADED_DETAILS)
            return result

    def _arm_promote_deadline(self) -> None:
        if self._promote_deadline is None:
            self._promote_deadline = (
                asyncio.get_running_loop().time() + self._promote_after_s
            )

    def _clear_promote_deadline(self) -> None:
        self._promote_deadline = None

    def _remaining_until_promote(self) -> float | None:
        if self._promote_deadline is None:
            return None
        return max(
            0.0, self._promote_deadline - asyncio.get_running_loop().time()
        )

    def _maybe_promote(self) -> bool:
        if self._role != "standby" or self._promote_deadline is None:
            return False
        if asyncio.get_running_loop().time() < self._promote_deadline:
            return False
        self._promote()
        return True

    def _promote(self) -> None:
        if self._role != "standby":
            return
        new_term = max(self._term, self._last_seen_term) + 1
        self._term = new_term
        self._last_seen_term = new_term
        self._term_file.write(new_term)
        self._become_primary()

    def _retry_timeout(self) -> float:
        remaining = self._remaining_until_promote()
        if remaining is None:
            return self._dial_retry_s
        return min(self._dial_retry_s, remaining)

    async def _wait_or_wake(self, timeout: float | None) -> None:
        if self._wake_event.is_set():
            self._wake_event.clear()
            return
        try:
            await asyncio.wait_for(self._wake_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            return
        self._wake_event.clear()

    def _apply_welcome(self, term: int, snapshot: dict) -> None:
        self._restore_snapshot(snapshot)
        if term > self._term:
            self._term = term
            self._term_file.write(term)
        self._last_seen_term = max(self._last_seen_term, self._term)
        log_event("SNAPSHOT_APPLIED", self._service, term=self._term)

    async def _consume_standby_stream(self, client: StreamClient) -> None:
        """Consume MUTATION y HEARTBEAT del primario hasta perder el stream."""
        while self._role == "standby":
            try:
                message = await asyncio.wait_for(
                    client.receive(), timeout=self._dead_after_s
                )
            except (TransportError, OSError, asyncio.TimeoutError):
                return
            if self._role != "standby":
                return

            msg = message.get("msg")
            if msg == "MUTATION":
                term = message.get("term")
                transition = message.get("transition")
                if (
                    isinstance(term, bool)
                    or not isinstance(term, int)
                    or not isinstance(transition, dict)
                ):
                    return
                if term < self._term:
                    try:
                        await client.send({"msg": "REJECT", "term": self._term})
                    except (TransportError, OSError):
                        return
                    log_event("MIRROR_REJECTED", self._service, term=term)
                    continue
                if term > self._term:
                    self._term = term
                    self._last_seen_term = term
                    self._term_file.write(term)
                self._apply_transition(transition)
                try:
                    await client.send({"msg": "APPLY_ACK", "term": term})
                except (TransportError, OSError):
                    return
            elif msg == "HEARTBEAT":
                term = message.get("term")
                if isinstance(term, bool) or not isinstance(term, int):
                    return
                if term > self._term:
                    self._term = term
                    self._last_seen_term = term
                    self._term_file.write(term)
            else:
                return

    async def _dial_loop(self) -> None:
        """Dial loop del standby: JOIN/WELCOME/YIELD, stream y promoción."""
        while True:
            if self._role == "primary":
                await self._wait_or_wake(None)
                continue
            if self._maybe_promote():
                continue

            address = self.peer_mirror_address
            if address is None:
                await self._wait_or_wake(self._retry_timeout())
                continue

            remaining = self._remaining_until_promote()
            if remaining is not None and remaining <= 0:
                self._maybe_promote()
                continue
            connect_timeout = self._mirror_timeout_s
            if remaining is not None:
                connect_timeout = min(connect_timeout, remaining)

            client = StreamClient(address, connect_timeout_s=connect_timeout)
            got_welcome = False
            try:
                await client.connect()
                await client.send(
                    {"msg": "JOIN", "term": self._term, "index": self._index}
                )
                wait_timeout = self._mirror_timeout_s
                remaining = self._remaining_until_promote()
                if remaining is not None:
                    if remaining <= 0:
                        self._maybe_promote()
                        continue
                    wait_timeout = min(wait_timeout, remaining)
                response = await asyncio.wait_for(
                    client.receive(), timeout=wait_timeout
                )
                if self._role != "standby":
                    continue

                msg = response.get("msg")
                if msg == "YIELD":
                    self._become_primary()
                elif msg == "WELCOME":
                    term = response.get("term")
                    snapshot = response.get("snapshot")
                    if (
                        isinstance(term, bool)
                        or not isinstance(term, int)
                        or not isinstance(snapshot, dict)
                        or term < self._term
                    ):
                        raise ProtocolViolation("WELCOME inválido")
                    self._apply_welcome(term, snapshot)
                    self._clear_promote_deadline()
                    got_welcome = True
                    await self._consume_standby_stream(client)
                else:
                    raise ProtocolViolation("Respuesta de handshake inválida")
            except (TransportError, OSError, asyncio.TimeoutError):
                pass
            finally:
                await client.close()

            if self._role == "standby" and got_welcome:
                self._arm_promote_deadline()
            if self._role == "standby" and not self._maybe_promote():
                await self._wait_or_wake(self._retry_timeout())
