"""Guardián de regresión: identity, registry y broker ya no dependen de Ray."""
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

NATIVE_MODULES = [
    "identity/client.py",
    "identity/service.py",
    "registry/client.py",
    "registry/node.py",
    "registry/gossip.py",
    "broker/client.py",
    "broker/server.py",
    "broker/store.py",
]


@pytest.mark.parametrize("relative_path", NATIVE_MODULES)
def test_native_module_has_no_ray_dependency(relative_path):
    source = (ROOT / relative_path).read_text(encoding="utf-8")
    assert "import ray" not in source
    assert "ray_support" not in source


def test_legacy_ray_broker_service_removed():
    assert not (ROOT / "broker/service.py").exists()
