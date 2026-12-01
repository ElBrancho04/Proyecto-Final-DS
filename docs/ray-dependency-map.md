# Mapa de dependencias del middleware — Fase 1 (Ray)

Este mapa indica, para cada requisito distribuido de la plataforma, qué lo provee hoy: **Ray**
(el runtime), **código propio** (nuestros servicios) o **mixto**. Fue construido a partir de
los experimentos formales (EXP-1..4, evidencia en `docs/evidence/`), la demo de los 9
escenarios y la suite de pruebas (172 casos, 17 de ellos E2E contra el stack real). Es el
inventario de lo que el rediseño nativo de la Fase 2 tendrá que proveer explícitamente.

**Resumen:** Ray aporta el transporte distribuido genérico (ejecución remota, procesos,
resolución de nombres, detección de muerte, serialización). Todo lo específico del dominio —
registro replicado con leases, entrega at-least-once duradera, idempotencia, orquestación de
flujos, identidad, seguridad — es código propio. Ningún requisito del tema está resuelto por
Ray.

| Requisito | Mecanismo en la Fase 1 | Origen | Evidencia observada | Pregunta para el rediseño nativo |
|---|---|---|---|---|
| Ejecución remota y procesos | Un actor por servicio/agente; cada uno en su propio proceso worker | **Ray** | `make_up_formal.txt`: ACTOR_READY con pid distinto para los 6 servicios y los 5 agentes | ¿Qué protocolo de worker se necesita? ¿Proceso por servicio o multiplexado? |
| Resolución de servicios | Resolución por nombre vía GCS (`ray.get_actor`), con caché de handles y re-resolución ante muerte | **Ray** + código propio (caché) | EXP-1: nombre libre tras kill y reutilizable al recrear; `ACTOR_ALREADY_EXISTS` en relanzamientos idempotentes | ¿Registro, bootstrap estático, gossip, DHT o coordinador? |
| Detección de caída | Error de actor muerto propagado en la llamada (`ActorDiedError`), inmediato para llamadas en vuelo y posteriores | **Ray** | EXP-1: detección en 3.0 ms; handle cacheado también falla | ¿Cómo se produce la sospecha de muerte y qué cambia en el sistema al sospechar? |
| Ciclo de vida de servicios | Actores detached que sobreviven al proceso que los creó; arranque idempotente del stack | **Ray** (detached) + **código propio** (start/stop, recuperación de pasos, spawns idempotentes) | EXP-1: detached no se reinicia tras kill; demo S8: relanzamiento con el resto del stack intacto | ¿Quién reinicia procesos caídos y con qué política? |
| Reinicio automático | No usado: `no_restart=True` en todas las inyecciones de fallo; la recuperación es responsabilidad de la plataforma (re-publicación, reentrega, reasignación de pasos) | decisión de diseño (código propio) | EXP-1: sin reincorporación del actor muerto; EXP-3: el flujo completa vía reentrega, no vía reinicio | ¿Qué política de reinicio necesita la aplicación, si alguna? |
| Planificación y recursos | Cuota de CPU declarada por actor (`num_cpus`); colocación decidida por Ray | **Ray** | `make up`: colocación de actores en workers del nodo | ¿Hace falta planificación dinámica de recursos para este dominio? |
| Resultado remoto | Retorno de llamada a actor esperado directamente (ObjectRef implícito, serialización por el object store) | **Ray** | Todos los clientes; sin almacén de resultados propio | ¿Basta un identificador + almacén de resultados, o respuestas en cola? |
| Estado de servicio | SQLite por servicio (identity.db, broker.db, orchestrator.db), rutas absolutas fijadas por el bootstrap | **Código propio** | E2E-1: identidad sobrevive reinicios; EXP-3: `persisted_task` con pasos, intentos e historial completos tras el fallo | ¿Qué proceso es dueño de cada estado y cómo se recupera? |
| Reintento de llamadas de infraestructura | Re-resolución del actor + 1 reintento ante error de actor muerto; failover round-robin entre nodos de registro; sin failover ante errores de aplicación | **Código propio** | EXP-2: publish durante la caída de registry1 en 4.3 ms; E2E-9: AUTH_ERROR viaja sin failover | ¿Qué operaciones son realmente repetibles y cuáles son respuestas definitivas? |
| Membresía de agentes | Registro propio con leases (15 s), discovery con filtros y ranking; replicación por gossip (1 s, estado completo, LWW) | **Código propio** | EXP-2: resincronización del nodo relanzado con 8 entradas y cero pérdidas; E2E-2/3/8 | ¿Cómo se representa la membresía sin Ray: registro compartido, gossip, algo más simple? |
| Entrega de mensajes | Broker propio sobre SQLite: colas cap.*/reply.*/dlq.*, at-least-once | **Código propio** | EXP-3: mensaje sobrevive al crash del consumidor (IN_FLIGHT → reentrega → ACKED); E2E-4/6 | ¿Qué durabilidad se exige y qué punto único de fallo se acepta? |
| Reentrega y duplicados | Visibility timeout 30 s, reaper cada 2 s, reencolado con contador de intentos, DLQ tras 3 fallos | **Código propio** | EXP-3: reentrega a ~31 s del consumo original, absorbida o re-ejecutada según la caché | ¿Quién detecta consumidores muertos y en qué granularidad? |
| Idempotencia y duplicados | Caché de respuestas por proceso (TTL 5 min) + deduplicación de ejecuciones concurrentes por clave | **Código propio** | EXP-3: corrida A absorbida (BUS_IDEMPOTENCY_HIT), corrida B re-ejecutada (~7 s de handler) | ¿Dónde vive la deduplicación para sobrevivir a reinicios del receptor? |
| Reintentos de flujo (orquestación) | Orquestador como única capa de reintento: 3 intentos por paso con la misma idempotency_key y esperas de 1/2/4 s; VALIDATION_ERROR sin reintento; sin instancia viva no publica | **Código propio** | EXP-4 fase B: FAILED con exactamente 3 mensajes y 2 STEP_RETRY; EXP-4 fase A: el bus amplifica 1+3 con una sola clave | ¿Qué garantías de ejecución de flujo exige el dominio y quién reintenta? |
| Observabilidad | Logs JSON estructurados por evento (con correlation_id, pid, node_id) + evidencia estructurada JSONL por experimento; panel de Ray como complemento | **Código propio** + Ray (dashboard) | `docs/evidence/*.jsonl` y capturas de consola de la corrida formal | ¿Qué evidencia debe exponer el diseño nativo para diagnosticar fallos sin runtime? |
| Seguridad | JWT HS256 emitido por identity; validación local (firma, expiración, match de agent_id) en cada nodo del registro; verificación fuerte con estado en identity | **Código propio** (Ray no autentica procesos del clúster) | E2E-9: AUTH_ERROR ante token inválido/expirado en publish/renew/withdraw; heartbeat de agente desactivado; replay F21 observado aceptado | ¿Quién es confiable para hacer qué y cómo se impone sin secreto compartido frágil? |

## Puntos únicos de fallo declarados

- **identity** — servicio único; su caída impide registrar identidades nuevas y renovar
  tokens. Las identidades existentes sobreviven (disco) pero un token expirado durante la
  caída obliga a esperar al relanzamiento.
- **broker** — servicio único; su caída detiene toda entrega y ejecución de pasos. Los
  mensajes persisten en disco y se procesan al volver; nada se pierde, solo se demora.
- **orchestrator** — servicio único; su caída congela las tareas no terminales, que se
  reanudan al arrancar (los pasos RUNNING vuelven a PENDING con la misma idempotency_key).

No son puntos únicos: el registro (tres nodos simétricos con gossip y failover en el cliente,
EXP-2) y los agentes (instancias reemplazables; el flujo completa con un reemplazo tardío,
EXP-3).

## Qué no aporta Ray a este tema

La entrega de mensajes duradera (broker sobre SQLite), la reentrega con visibility timeout y
DLQ, la idempotencia por clave, el registro de capacidades con leases y gossip, la
orquestación de flujos multi-paso con historial, la identidad con JWT y la observabilidad
estructurada: todo es código propio. Ray aporta exclusivamente el sustrato genérico —
procesos remotos, nombres, muerte detectable, serialización — que la Fase 2 deberá reemplazar
con mecanismos explícitos cuyo diseño se anticipa en la columna de preguntas.