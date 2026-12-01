# EXP-2 — Caída de registry1 y resincronización al relanzarlo

- **Escenario:** F1 · fallo de un único proceso + F2 · caída y reinicio + F7 · sanación y
  reconciliación, aplicados al registro replicado.
- **Carga de trabajo:** publicación y descubrimiento continuos vía RegistryClient (round-robin
  con failover) mientras el nodo está caído; publicación de una entrada durante la caída y
  verificación de su presencia en el nodo tras la resincronización.
- **Afirmación bajo prueba:** la caída de un nodo de registro no interrumpe las operaciones
  (publicar/descubrir) gracias al failover del cliente; el nodo relanzado reconstruye su estado
  completo por gossip — incluidas las entradas publicadas durante su caída — sin intervención y
  sin pérdida de entradas.
- **Predicción:**
  - publicación durante la caída < 500 ms (piloto: 4.5 ms) y sin error;
  - descubrimiento durante la caída < 1 s (piloto: 260 ms);
  - relanzamiento (start_platform idempotente) < 3 s (piloto: 746 ms);
  - resincronización < 3 s (piloto: 260 ms — convergencia en la primera ronda de gossip);
  - before_present = true y during_present = true: cero entradas perdidas;
  - evento STATE_MERGED con applied ≥ 1 en el nodo relanzado.
- **Configuración:** LEASE_S=15, GOSSIP_S=1, tres nodos simétricos con estado en memoria (sin
  persistencia: la reconstrucción depende exclusivamente del gossip), RegistryClient con failover
  ante errores de infraestructura, relanzamiento vía start_platform().
- **Disparador del fallo:** kill_service("registry1") tras convergencia de la línea base;
  relanzamiento vía start_platform() tras verificar la operación durante la caída.
- **Evidencia recopilada:** `docs/evidence/exp2_registry_outage_20261201_040353.jsonl`
  (latencias, resync_state con las claves persistidas en el nodo relanzado) + evento STATE_MERGED
  del nodo relanzado en el log.
- **Resultado observado:** todas las métricas dentro de lo previsto. Publicación durante la
  caída: 4.3 ms, sin error. Descubrimiento durante la caída: 258.2 ms. Relanzamiento
  (start_platform idempotente): 899.9 ms. Resincronización: 5.6 ms — la entrada publicada
  durante la caída ya estaba presente en la primera verificación tras el relanzamiento (una
  réplica vecina empujó el estado durante la ventana de arranque; el nodo relanzado registró
  STATE_MERGED con applied=8, el estado completo). Estado persistido en el nodo relanzado:
  8 entradas — las 6 capacidades base (echo.text, math.add, math.sub, io.sleep, math.mul,
  workflow.echo_math) más exp2.before y exp2.during; before_present=true, during_present=true.
- **Conclusión:** la predicción se cumplió en su totalidad. El failover del cliente hace la
  caída de un nodo transparente para publicar y descubrir, y el gossip reconstruye el nodo
  relanzado sin intervención y sin pérdida de entradas. Queda establecida la garantía de
  tolerancia a fallos del registro: ningún nodo único es punto único de fallo del servicio de
  descubrimiento.
- **Incertidumbre restante:** demuestra la reconciliación de un nodo relanzado con estado
  vacío; no cubre la pérdida simultánea de los tres nodos (el estado en memoria se perdería y
  los agentes vivos lo reconstruirían republicando — límite conocido declarado), ni el conflicto
  LWW con escrituras concurrentes en dos nodos distintos durante la caída. La velocidad de
  resincronización observada (5.6 ms) depende de que un par empujara durante la ventana de
  arranque; con un par elegido al azar cada ronda, el peor caso razonable sigue siendo < 3 s.