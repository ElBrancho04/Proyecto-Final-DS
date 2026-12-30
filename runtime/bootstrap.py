"""Bootstrap heredado de la Fase 1 sobre Ray (retirado en la Fase 2).

El arranque nativo se delega al Supervisor (Bloque 6). Este módulo se conserva
temporalmente para no romper la importación de la suite E2E mientras se migra.
"""


def start_platform() -> None:
    raise RuntimeError(
        "El bootstrap sobre Ray fue retirado en la Fase 2; "
        "el arranque nativo se implementa con el Supervisor (Bloque 6)."
    )


def stop_platform() -> None:
    return None


if __name__ == "__main__":
    start_platform()
