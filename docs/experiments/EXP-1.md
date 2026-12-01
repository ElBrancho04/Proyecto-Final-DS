# EXP-1 — Comportamiento de Ray ante la muerte de actores

- **Escenario:** F1 · fallo de un único proceso + F2 · caída y reinicio, aplicados a actores Ray
  de prueba (sondas propias, sin tocar los servicios del stack).
- **Carga de trabajo:** llamadas secuenciales a una sonda propia (ProbeActor, detached): `ping` y
  `slow(5)`; una llamada en vuelo al momento de la muerte.
- **Afirmación bajo prueba:** ante la muerte abrupta de un actor, Ray entrega un error de actor
  muerto de forma inmediata tanto a llamadas en vuelo como a llamadas posteriores, no reinicia
  actores detached con `no_restart=True`, libera el nombre al morir, y los handles antiguos no se
  recuperan aunque el actor se recree con el mismo nombre.
- **Predicción:**
  - llamada en vuelo → `ActorDiedError` con detección < 500 ms (piloto: 4.4 ms);
  - llamada posterior con handle en caché → `ActorDiedError`;
  - nombre libre inmediatamente tras el kill y estable 2 s después (sin reinicio automático);
  - recrear con el mismo nombre funciona y el handle viejo sigue fallando (`ActorDiedError`);
  - `ray.get_actor` fresco tras la recreación responde correctamente;
  - limpieza verificada: el nombre queda libre tras matar la segunda sonda.
- **Configuración:** clúster local de un nodo (el del stack; el stack no se toca); sonda detached
  `exp1-probe` en namespace `plataforma`; kills con `ray.kill(no_restart=True)`; latencias medidas
  con `time.monotonic`.
- **Disparador del fallo:** `ray.kill` de la sonda con una llamada `slow(5)` en vuelo (a ~1 s de
  emitida); recreación manual posterior con el mismo nombre.
- **Evidencia recopilada:** `docs/evidence/exp1_ray_probe_<marca_de_tiempo>.jsonl` (8
  observaciones con desenlace y detección en ms).
- **Resultado observado:** PENDIENTE.
- **Conclusión:** PENDIENTE.
- **Incertidumbre restante:** este experimento caracteriza el comportamiento de Ray en un clúster
  local de un nodo; no demuestra el comportamiento ante la muerte de un nodo físico completo
  (pérdida simultánea de todos sus actores). (Se completa tras la ejecución si surge algo
  adicional.)