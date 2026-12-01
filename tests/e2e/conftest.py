import ray
import pytest

from common.config import RAY_NAMESPACE
from runtime.bootstrap import start_platform, stop_platform


@pytest.fixture(scope="session", autouse=True)
def ray_platform():
    """Deja la plataforma como la encontró.

    Si ya estaba levantada (make up), el teardown no la baja y sigue operativa
    para smoke/chaos/demo después de los tests; si la fixture la levantó, la
    baja al terminar la sesión.
    """
    was_up = True
    try:
        ray.get_actor("broker", namespace=RAY_NAMESPACE)
    except ValueError:
        was_up = False

    start_platform()
    yield
    if not was_up:
        stop_platform()