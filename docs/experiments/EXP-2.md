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
- **Evidencia recopilada:** `docs/evidence/exp2_registry_outage_<marca_de_tiempo>.jsonl`
  (latencias, resync_state con las claves persistidas en el nodo relanzado) + evento STATE_MERGED
  del nodo relanzado en el log.
- **Resultado observado:** PENDIENTE.
- **Conclusión:** PENDIENTE.
- **Incertidumbre restante:** demuestra la reconciliación de un nodo relanzado con estado vacío;
  no cubre la pérdida simultánea de los tres nodos (el estado en memoria se perdería y los
  agentes vivos lo reconstruirían republicando — límite conocido declarado), ni el conflicto LWW
  con escrituras concurrentes en dos nodos distintos durante la caída. (Se completa tras la
  ejecución si surge algo adicional.)