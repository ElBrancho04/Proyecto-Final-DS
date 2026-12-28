"""Transporte RPC sobre TCP con mensajes NDJSON."""
import asyncio
import inspect
import json
from typing import Any, Callable

from common.errors import PlatformError
from common.ids import new_id
from common.logging import log_event

MAX_MESSAGE_BYTES = 10 * 1024 * 1024
# Límite del StreamReader ligeramente superior para poder detectar excesos en readline.
STREAM_LIMIT = MAX_MESSAGE_BYTES + 1


class TransportError(Exception):
    """Error base del transporte RPC."""


class PeerDisconnected(TransportError):
    """El par cerró la conexión."""


class PeerUnavailable(TransportError):
    """No se pudo establecer conexión con el par."""


class RequestTimeout(TransportError):
    """No se recibió respuesta dentro del plazo configurado."""


class ProtocolViolation(TransportError):
    """Mensaje malformado o que excede el límite permitido."""


async def send_message(writer: asyncio.StreamWriter, obj: dict) -> None:
    """Serializa un objeto como una línea NDJSON UTF-8 y la envía."""
    payload = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
    writer.write(payload)
    await writer.drain()


async def receive_message(reader: asyncio.StreamReader) -> dict:
    """Lee una línea NDJSON y la decodifica como diccionario."""
    try:
        line = await reader.readline()
    except (ValueError, asyncio.LimitOverrunError) as exc:
        raise ProtocolViolation("El mensaje excede el límite permitido") from exc

    if not line:
        raise PeerDisconnected("El par cerró la conexión")
    if len(line) > MAX_MESSAGE_BYTES:
        raise ProtocolViolation(
            f"El mensaje ocupa {len(line)} bytes y excede el límite de {MAX_MESSAGE_BYTES}"
        )

    try:
        obj: Any = json.loads(line)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ProtocolViolation("Mensaje JSON inválido") from exc

    if not isinstance(obj, dict):
        raise ProtocolViolation("El mensaje debe ser un objeto JSON")
    return obj


def _error_response(request_id: str | None, code: str, details: str) -> dict:
    """Construye un sobre de error uniforme para el protocolo RPC."""
    return {
        "id": request_id,
        "ok": False,
        "error": {"code": code, "details": details},
    }


class RpcServer:
    """Servidor TCP que despacha solicitudes NDJSON a handlers registrados.

    Contrato de handlers: reciben argumentos posicionales y su valor de retorno
    (o el de la corrutina que devuelvan) debe ser serializable a JSON.
    """

    def __init__(self, host: str, port: int, handlers: dict[str, Callable[..., Any]]):
        self._host = host
        self._port = port
        self._handlers = dict(handlers)
        self._server: asyncio.AbstractServer | None = None
        self._connections: set[asyncio.StreamWriter] = set()
        self._connection_tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        """Inicia el listener TCP; admite port=0 para obtener un puerto efímero."""
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._track_connection,
            self._host,
            self._port,
            limit=STREAM_LIMIT,
        )

    @property
    def port(self) -> int:
        """Puerto real asignado al listener."""
        if self._server is None or not self._server.sockets:
            return 0
        return int(self._server.sockets[0].getsockname()[1])

    async def stop(self) -> None:
        """Cierra el listener, las conexiones activas y sus tareas asociadas."""
        server, self._server = self._server, None
        if server is not None:
            server.close()

        tasks = list(self._connection_tasks)
        for task in tasks:
            task.cancel()
        for writer in list(self._connections):
            writer.close()

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if server is not None:
            await server.wait_closed()

    def _track_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Registra la conexión antes de lanzar su corrutina de atención."""
        self._connections.add(writer)
        task = asyncio.create_task(self._serve_connection(reader, writer))
        self._connection_tasks.add(task)

        def _on_done(done: asyncio.Task[None]) -> None:
            self._connection_tasks.discard(done)
            self._connections.discard(writer)

        task.add_done_callback(_on_done)

    async def _serve_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Atiende una conexión hasta que el cliente se desconecta o falla."""
        try:
            while True:
                try:
                    request = await receive_message(reader)
                except PeerDisconnected:
                    break
                except ProtocolViolation as exc:
                    try:
                        await send_message(
                            writer,
                            _error_response(None, "PROTOCOL_VIOLATION", str(exc)),
                        )
                    except Exception:
                        pass
                    break

                response = await self._handle_request(request)
                try:
                    await send_message(writer, response)
                except (TypeError, ValueError) as exc:
                    if not response.get("ok"):
                        raise
                    log_event(
                        "RPC_HANDLER_ERROR",
                        "rpc-server",
                        correlation_id=response["id"],
                        method=request["method"],
                        error=f"resultado no serializable a JSON: {exc}",
                    )
                    await send_message(
                        writer,
                        _error_response(
                            response["id"],
                            "INTERNAL_ERROR",
                            f"resultado no serializable a JSON: {exc}",
                        ),
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            # Un cliente defectuoso o un fallo de escritura nunca tumba el servidor.
            pass
        finally:
            self._connections.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_request(self, req: dict) -> dict:
        """Valida y despacha una solicitud, traduciendo errores a sobres RPC."""
        if not isinstance(req, dict):
            return _error_response(
                None, "PROTOCOL_VIOLATION", "La solicitud debe ser un objeto JSON"
            )

        req_id = req.get("id")
        method = req.get("method")
        if not isinstance(req_id, str):
            return _error_response(
                None, "PROTOCOL_VIOLATION", "Campo 'id' ausente o inválido"
            )
        if not isinstance(method, str):
            return _error_response(
                None, "PROTOCOL_VIOLATION", "Campo 'method' ausente o inválido"
            )

        args = req.get("args", [])
        if not isinstance(args, list):
            return _error_response(
                None, "PROTOCOL_VIOLATION", "Campo 'args' debe ser una lista"
            )

        handler = self._handlers.get(method)
        if handler is None:
            return _error_response(
                req_id, "UNKNOWN_METHOD", f"Método desconocido: {method}"
            )

        try:
            result = handler(*args)
            if inspect.isawaitable(result):
                result = await result
        except PlatformError as exc:
            return _error_response(req_id, exc.code, exc.details)
        except Exception as exc:
            log_event(
                "RPC_HANDLER_ERROR",
                "rpc-server",
                correlation_id=req_id,
                method=method,
                error=str(exc),
            )
            return _error_response(req_id, "INTERNAL_ERROR", str(exc))

        return {"id": req_id, "ok": True, "result": result}


class _RpcConnection:
    """Estado aislado de una conexión física del cliente RPC."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.pending: dict[str, asyncio.Future[dict]] = {}
        self.write_lock = asyncio.Lock()
        self.reader_task: asyncio.Task[None] | None = None
        self.closed = False


class RpcClient:
    """Cliente RPC con conexión persistente, multiplexado y reconexión única."""

    def __init__(
        self,
        address: tuple[str, int],
        *,
        timeout_s: float = 10.0,
        connect_timeout_s: float = 3.0,
    ) -> None:
        self._address = address
        self._timeout_s = timeout_s
        self._connect_timeout_s = connect_timeout_s
        self._connection: _RpcConnection | None = None
        self._connect_lock = asyncio.Lock()

    async def call(self, method: str, *args: Any) -> Any:
        """Ejecuta una llamada RPC posicional con timeout y un reintento por desconexión."""
        request_id = new_id()
        request = {"id": request_id, "method": method, "args": list(args)}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._timeout_s
        last_error: BaseException | None = None

        for attempt in range(2):
            if deadline - loop.time() <= 0:
                raise RequestTimeout(
                    f"Tiempo de espera agotado antes de llamar a '{method}'"
                )

            conn = await self._ensure_connection()
            future: asyncio.Future[dict] = loop.create_future()
            conn.pending[request_id] = future
            try:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise asyncio.TimeoutError
                response = await asyncio.wait_for(
                    self._send_and_wait(conn, request, future),
                    timeout=remaining,
                )
            except asyncio.TimeoutError:
                conn.pending.pop(request_id, None)
                await self._invalidate(
                    conn, PeerDisconnected("Conexión cerrada tras timeout RPC")
                )
                raise RequestTimeout(
                    f"Tiempo de espera agotado esperando respuesta de '{method}'"
                ) from None
            except ProtocolViolation as exc:
                conn.pending.pop(request_id, None)
                await self._invalidate(conn, ProtocolViolation(str(exc)))
                raise
            except (PeerDisconnected, OSError) as exc:
                conn.pending.pop(request_id, None)
                await self._invalidate(
                    conn, PeerDisconnected(str(exc) or "Conexión RPC perdida")
                )
                last_error = exc
                if attempt == 0:
                    continue
                raise PeerUnavailable(
                    f"No se pudo completar la llamada '{method}' tras reconectar: {exc}"
                ) from exc
            except asyncio.CancelledError:
                conn.pending.pop(request_id, None)
                raise
            except Exception:
                conn.pending.pop(request_id, None)
                raise
            finally:
                conn.pending.pop(request_id, None)

            if response["ok"]:
                return response.get("result")
            error = response["error"]
            raise PlatformError(error["code"], error["details"])

        raise PeerUnavailable(f"No se pudo completar la llamada '{method}'") from last_error

    async def close(self) -> None:
        """Cierra la conexión activa y cancela su tarea lectora."""
        async with self._connect_lock:
            conn, self._connection = self._connection, None
        if conn is not None:
            await self._invalidate(conn, PeerDisconnected("Cliente RPC cerrado"))

    async def _ensure_connection(self) -> _RpcConnection:
        async with self._connect_lock:
            conn = self._connection
            if conn is not None and self._is_usable(conn):
                return conn
            if conn is not None:
                await self._invalidate(
                    conn, PeerDisconnected("Conexión RPC no utilizable")
                )

            host, port = self._address
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port, limit=STREAM_LIMIT),
                    timeout=self._connect_timeout_s,
                )
            except (asyncio.TimeoutError, OSError) as exc:
                raise PeerUnavailable(
                    f"No se pudo conectar a {host}:{port}: {exc}"
                ) from exc

            conn = _RpcConnection(reader, writer)
            self._connection = conn
            conn.reader_task = asyncio.create_task(self._reader_loop(conn))
            return conn

    @staticmethod
    def _is_usable(conn: _RpcConnection) -> bool:
        return (
            not conn.closed
            and not conn.writer.is_closing()
            and conn.reader_task is not None
            and not conn.reader_task.done()
        )

    async def _send_and_wait(
        self,
        conn: _RpcConnection,
        request: dict,
        future: asyncio.Future[dict],
    ) -> dict:
        async with conn.write_lock:
            await send_message(conn.writer, request)
        return await future

    async def _reader_loop(self, conn: _RpcConnection) -> None:
        error: Exception | None = None
        try:
            while True:
                response = await receive_message(conn.reader)
                response_id = response.get("id")
                ok = response.get("ok")
                if not isinstance(response_id, str) or not isinstance(ok, bool):
                    raise ProtocolViolation("Respuesta RPC malformada")

                if ok:
                    if "result" not in response:
                        raise ProtocolViolation("Respuesta RPC sin campo 'result'")
                else:
                    err = response.get("error")
                    if (
                        not isinstance(err, dict)
                        or not isinstance(err.get("code"), str)
                        or not isinstance(err.get("details"), str)
                    ):
                        raise ProtocolViolation("Respuesta de error RPC malformada")

                future = conn.pending.pop(response_id, None)
                if future is None:
                    log_event(
                        "STALE_RESPONSE",
                        "rpc-client",
                        correlation_id=response_id,
                    )
                    continue
                if not future.done():
                    future.set_result(response)
        except asyncio.CancelledError:
            error = PeerDisconnected("Conexión RPC cerrada")
            raise
        except (PeerDisconnected, ProtocolViolation) as exc:
            error = exc
        except Exception as exc:
            error = PeerDisconnected(f"Error leyendo respuesta RPC: {exc}")
        finally:
            conn.closed = True
            if self._connection is conn:
                self._connection = None
            self._fail_pending(
                conn, error or PeerDisconnected("Conexión RPC cerrada")
            )
            conn.writer.close()
            try:
                await conn.writer.wait_closed()
            except Exception:
                pass

    @staticmethod
    def _fail_pending(conn: _RpcConnection, error: Exception) -> None:
        pending = list(conn.pending.values())
        conn.pending.clear()
        for future in pending:
            if future.done():
                continue
            if isinstance(error, ProtocolViolation):
                future.set_exception(ProtocolViolation(str(error)))
            else:
                future.set_exception(
                    PeerDisconnected(str(error) or "Conexión RPC perdida")
                )

    async def _invalidate(self, conn: _RpcConnection, error: Exception) -> None:
        conn.closed = True
        if self._connection is conn:
            self._connection = None
        self._fail_pending(conn, error)
        conn.writer.close()

        reader_task = conn.reader_task
        if (
            reader_task is not None
            and reader_task is not asyncio.current_task()
            and not reader_task.done()
        ):
            reader_task.cancel()
            await asyncio.gather(reader_task, return_exceptions=True)
        try:
            await conn.writer.wait_closed()
        except Exception:
            pass


class FailoverRpcClient:
    """Cliente RPC con rotación y failover entre varias direcciones."""

    def __init__(
        self,
        addresses: list[tuple[str, int]],
        *,
        timeout_s: float = 10.0,
        connect_timeout_s: float = 3.0,
    ) -> None:
        self._clients = [
            RpcClient(address, timeout_s=timeout_s, connect_timeout_s=connect_timeout_s)
            for address in addresses
        ]
        self._index = 0

    async def call(self, method: str, *args: Any) -> Any:
        """Ejecuta la llamada con failover ante fallos de transporte o UNAVAILABLE."""
        total = len(self._clients)
        if total == 0:
            raise PlatformError(
                "REQUEST_FAILED", "Sin respuesta de ninguna réplica (sin direcciones)"
            )

        last_error: Exception | None = None
        for _ in range(total):
            client = self._clients[self._index % total]
            self._index += 1
            try:
                return await client.call(method, *args)
            except TransportError as exc:
                last_error = exc
            except PlatformError as exc:
                if exc.code != "UNAVAILABLE":
                    raise
                last_error = exc
        raise PlatformError(
            "REQUEST_FAILED",
            f"Sin respuesta de ninguna réplica ({last_error})",
        ) from last_error

    async def close(self) -> None:
        """Cierra todos los clientes internos."""
        for client in self._clients:
            await client.close()


class StreamClient:
    """Conexión TCP persistente sin protocolo request/response ni reconexión automática."""

    def __init__(
        self,
        address: tuple[str, int],
        *,
        connect_timeout_s: float = 3.0,
    ) -> None:
        self._address = address
        self._connect_timeout_s = connect_timeout_s
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None

    async def connect(self) -> None:
        """Abre la conexión; el llamador decide cuándo reconectar."""
        if self._writer is not None and not self._writer.is_closing():
            return
        if self._writer is not None:
            await self.close()

        host, port = self._address
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, limit=STREAM_LIMIT),
                timeout=self._connect_timeout_s,
            )
        except (asyncio.TimeoutError, OSError) as exc:
            raise PeerUnavailable(
                f"No se pudo conectar a {host}:{port}: {exc}"
            ) from exc

        self._reader = reader
        self._writer = writer

    async def send(self, obj: dict) -> None:
        """Envía un diccionario como una línea NDJSON."""
        writer = self._require_writer()
        try:
            await send_message(writer, obj)
        except OSError as exc:
            raise PeerDisconnected(f"El par cerró la conexión: {exc}") from exc

    async def receive(self) -> dict:
        """Recibe una línea NDJSON; propaga PeerDisconnected al cerrarse la conexión."""
        reader = self._require_reader()
        try:
            return await receive_message(reader)
        except OSError as exc:
            raise PeerDisconnected(f"El par cerró la conexión: {exc}") from exc

    async def close(self) -> None:
        """Cierra la conexión actual de forma idempotente."""
        writer, self._writer = self._writer, None
        self._reader = None
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def _require_reader(self) -> asyncio.StreamReader:
        if self._reader is None or self._writer is None or self._writer.is_closing():
            raise PeerDisconnected("Cliente de stream sin conexión")
        return self._reader

    def _require_writer(self) -> asyncio.StreamWriter:
        if self._reader is None or self._writer is None or self._writer.is_closing():
            raise PeerDisconnected("Cliente de stream sin conexión")
        return self._writer
