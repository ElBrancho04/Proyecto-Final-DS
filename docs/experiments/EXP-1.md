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
- **Evidencia recopilada:** `docs/evidence/exp1_ray_probe_20261201_040324.jsonl` (9 observaciones
  con desenlace y detección en ms).
- **Resultado observado:** todas las observaciones dentro de lo previsto. Llamada en vuelo:
  `ActorDiedError` con detección en 3.0 ms. Llamada posterior con handle en caché:
  `ActorDiedError`. Nombre libre inmediatamente tras el kill y estable 2 s después (sin reinicio
  automático del actor detached). Recreación con el mismo nombre exitosa (pid 37592, distinto del
  pid de la sonda original 37509); el handle viejo siguió fallando (`ActorDiedError`) y el
  `ray.get_actor` fresco respondió correctamente. Limpieza verificada (nombre libre al final).
- **Conclusión:** la predicción se cumplió en su totalidad. Ante la muerte abrupta de un actor,
  Ray detecta el fallo de forma inmediata (milisegundos) y lo propaga como error a las llamadas
  en vuelo y posteriores; no reinicia actores detached con `no_restart=True`; libera el nombre y
  permite recrearlo, sin que los handles antiguos se recuperen. Queda caracterizado qué aporta
  Ray en esta frontera — detección de muerte de proceso, resolución de nombres y semántica de
  handles — que el rediseño nativo deberá proveer explícitamente. Nota semántica: la llamada en
  vuelo fue abortada por el kill (no completada con resultado perdido); la protección del trabajo
  en curso en la plataforma no proviene de Ray sino del broker propio (at-least-once) — fue
  exactamente lo que EXP-3 demostró.
- **Incertidumbre restante:** caracteriza el comportamiento en un clúster local de un nodo; no
  demuestra la muerte de un nodo físico completo (pérdida simultánea de todos sus actores y del
  propio GCS), ni el comportamiento de llamadas en vuelo cuyo trabajo hubiera finalizado
  justamente antes del kill (no hay ventana de resultado perdido: el kill aborta la ejecución).