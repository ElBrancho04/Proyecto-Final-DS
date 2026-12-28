"""Topología de servicios: direcciones host:puerto por rol."""
import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

from common.errors import PlatformError

ROLE_IDENTITY = "identity"
ROLE_REGISTRY = "registry"
ROLE_BROKER = "broker"
ROLE_ORCHESTRATOR = "orchestrator"
ROLE_SUPERVISOR = "supervisor"

_DEFAULT_TOPOLOGY_FILE = Path(__file__).resolve().parent.parent / "config" / "topology.json"


def _resolve_path(path: str | None) -> Path:
    """Prioriza la ruta explícita, luego TOPOLOGY_FILE y por último la configuración del repo."""
    if path is not None:
        return Path(path).resolve()
    env_path = os.getenv("TOPOLOGY_FILE")
    if env_path:
        return Path(env_path).resolve()
    return _DEFAULT_TOPOLOGY_FILE


def _validate_topology(data: Any, source: Path) -> dict[str, list[list[str | int]]]:
    """Valida la estructura completa y normaliza el resultado."""
    if not isinstance(data, dict) or not data:
        raise PlatformError(
            "INVALID_PAYLOAD",
            f"Topología inválida en '{source}': se esperaba un objeto con roles",
        )

    topology: dict[str, list[list[str | int]]] = {}
    for role, entries in data.items():
        if not isinstance(role, str) or not role.strip():
            raise PlatformError(
                "INVALID_PAYLOAD",
                f"Topología inválida en '{source}': nombre de rol no válido",
            )
        if not isinstance(entries, list) or not entries:
            raise PlatformError(
                "INVALID_PAYLOAD",
                f"Topología inválida en '{source}': el rol '{role}' debe tener al menos una dirección",
            )

        normalized: list[list[str | int]] = []
        for entry in entries:
            if not isinstance(entry, list) or len(entry) != 2:
                raise PlatformError(
                    "INVALID_PAYLOAD",
                    f"Topología inválida en '{source}': cada dirección de '{role}' debe ser [host, port]",
                )
            host, port = entry
            if not isinstance(host, str) or not host.strip():
                raise PlatformError(
                    "INVALID_PAYLOAD",
                    f"Topología inválida en '{source}': host inválido en rol '{role}'",
                )
            if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
                raise PlatformError(
                    "INVALID_PAYLOAD",
                    f"Topología inválida en '{source}': puerto inválido en rol '{role}'",
                )
            normalized.append([host, port])
        topology[role] = normalized

    return topology


@lru_cache(maxsize=None)
def _load_topology_cached(path: str) -> dict[str, list[list[str | int]]]:
    source = Path(path)
    try:
        with source.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        raise PlatformError(
            "INVALID_PAYLOAD",
            f"No se pudo cargar la topología de '{source}': {exc}",
        ) from exc
    return _validate_topology(data, source)


def load_topology(path: str | None = None) -> dict:
    """Carga y valida la topología desde disco, con caché perezosa por ruta."""
    source = _resolve_path(path)
    cached = _load_topology_cached(str(source))
    # Se devuelve una copia para que el llamador no altere la caché del módulo.
    return {
        role: [[host, port] for host, port in entries]
        for role, entries in cached.items()
    }


def addresses(role: str) -> list[tuple[str, int]]:
    """Devuelve todas las direcciones de un rol como tuplas (host, port)."""
    topology = load_topology()
    entries = topology.get(role)
    if entries is None:
        raise PlatformError("NOT_FOUND", f"Rol '{role}' no definido en la topología")
    return [(host, port) for host, port in entries]


def primary(role: str) -> tuple[str, int]:
    """Devuelve la dirección primaria (primera) del rol."""
    return addresses(role)[0]


def standby(role: str) -> tuple[str, int]:
    """Devuelve la dirección standby (segunda) del rol, si existe."""
    entries = addresses(role)
    if len(entries) < 2:
        raise PlatformError("NOT_FOUND", f"El rol '{role}' no tiene dirección standby")
    return entries[1]
