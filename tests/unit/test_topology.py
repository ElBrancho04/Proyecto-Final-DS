import pytest

from common import topology
from common.errors import PlatformError


def test_real_topology_has_expected_address_counts():
    topo = topology.load_topology()
    assert len(topo[topology.ROLE_IDENTITY]) == 2
    assert len(topo[topology.ROLE_REGISTRY]) == 3
    assert len(topo[topology.ROLE_BROKER]) == 2
    assert len(topo[topology.ROLE_ORCHESTRATOR]) == 2
    assert len(topo[topology.ROLE_SUPERVISOR]) == 1


@pytest.mark.parametrize(
    "role",
    [
        topology.ROLE_IDENTITY,
        topology.ROLE_REGISTRY,
        topology.ROLE_BROKER,
        topology.ROLE_ORCHESTRATOR,
        topology.ROLE_SUPERVISOR,
    ],
)
def test_primary_and_standby_return_host_port_tuples(role):
    first = topology.primary(role)
    assert isinstance(first, tuple) and len(first) == 2
    assert isinstance(first[0], str) and isinstance(first[1], int)

    if len(topology.addresses(role)) > 1:
        second = topology.standby(role)
        assert isinstance(second, tuple) and len(second) == 2
        assert isinstance(second[0], str) and isinstance(second[1], int)


def test_standby_without_second_address_raises_not_found():
    with pytest.raises(PlatformError) as exc:
        topology.standby(topology.ROLE_SUPERVISOR)
    assert exc.value.code == "NOT_FOUND"


def test_invalid_topology_raises_invalid_payload(tmp_path):
    invalid = tmp_path / "topology.json"
    invalid.write_text('{"identity": []}', encoding="utf-8")

    with pytest.raises(PlatformError) as exc:
        topology.load_topology(str(invalid))
    assert exc.value.code == "INVALID_PAYLOAD"


def test_topology_file_env_override(tmp_path, monkeypatch):
    custom = tmp_path / "topology.json"
    custom.write_text('{"custom": [["localhost", 8000]]}', encoding="utf-8")
    monkeypatch.setenv("TOPOLOGY_FILE", str(custom))

    assert topology.load_topology() == {"custom": [["localhost", 8000]]}
    assert topology.addresses("custom") == [("localhost", 8000)]
