# Arquitectura — Plataforma Distribuida de Agentes y Capacidades (Fase 1)

Proyecto final de Sistemas Distribuidos (MatCom, UH) — tema P06: plataforma de middleware
distribuida que da identidad, descubrimiento por capacidades, mensajería con rechazos
explícitos, gestión del ciclo de vida de tareas y tolerancia a fallos a agentes deterministas.

Esta Fase 1 usa Ray como runtime temporal. El contrato externo que sobrevivirá al rediseño
nativo se define en [contract.md](contract.md); este documento describe la arquitectura con
Ray, el modelo de confianza y los límites conocidos. El análisis de qué aporta Ray y qué es
código propio está en [ray-dependency-map.md](ray-dependency-map.md).

## 1. Servicio y garantías

**Clientes:** aplicaciones externas, herramientas de verificación y agentes construidos sobre
el SDK. Ambos acceden por la misma fachada, `PlatformClient` (operaciones del contrato) y
`BaseAgent`/`MessageBus` (para servir capacidades). El detalle por operación — entradas,
salidas, errores y garantías — está congelado en contract.md; aquí se documentan las
garantías de sistema.

**Garantías de sistema** (cada una respaldada por pruebas o evidencia citada):

1. **Identidad persistente de agentes:** el `agent_id` sobrevive al reinicio del agente y del
   clúster completo (E2E-1; `AGENT_IDENTITY_REUSED` sobre clústeres frescos en
   `docs/evidence/make_up_formal.txt`).
2. **Descubrimiento por capacidad con leases:** registro replicado en tres nodos por gossip;
   la caída de un nodo es transparente y el nodo relanzado se resincroniza sin intervención
   ni pérdidas (EXP-2: resincronización completa, 8 entradas, en < 1 s).
3. **Entrega at-least-once con idempotencia por clave en el receptor:** un crash del consumidor
   a mitad del handler no pierde el mensaje; se reentrega tras el visibility timeout y la
   ejecución duplicada se absorbe por la caché de idempotencia o se re-ejecuta de forma
   explícita si la caché se perdió (EXP-3, ambas corridas COMPLETED con attempt=2).
4. **Reemplazo de instancias sin romper flujos:** el orquestador reasigna el paso con la misma
   idempotency_key y la tarea completa (EXP-3 y E2E-6: COMPLETED con attempt ≥ 2 y
   STEP_REASSIGNED).
5. **Ciclo de vida durable de tareas:** estado, pasos e historial append-only en SQLite; el
   orquestador reanuda al arrancar los pasos que quedaron en ejecución.
6. **Rechazos explícitos tipados:** toda solicitud atendida recibe response o reject con código,
   marca de reintento y correlation_id; la sobrecarga produce OVERLOADED retryable y la
   amplificación de reintentos está acotada por diseño (EXP-4: bus 1+3, orquestador exactamente
   3, nunca 4).
7. **Tolerancia al fallo del registro:** ningún nodo de registro es punto único de fallo del
   servicio de descubrimiento (EXP-2; E2E-8).

Lo que la plataforma **no** garantiza (alcance de la idempotencia por proceso, consistencia
inmediata del descubrimiento, autenticación de colas) está declarado como límite conocido en
la sección 5 y como no-garantía en contract.md.

## 2. Componentes y despliegue

![Diagrama de arquitectura](architecture.png)

Despliegue de referencia: un host con un nodo cabeza Ray; cada servicio y cada agente es un
actor detached con nombre en el namespace `plataforma`, ejecutado en su propio proceso worker
(evidencia: `ACTOR_READY` con pid distinto por actor en `docs/evidence/make_up_formal.txt`).
La misma topología se aplica sin cambios sobre un clúster multi-nodo de Ray; la ejecución
obligatoria de esta fase es local de un nodo.

| Componente | Responsabilidad | Estado | Protocolo | Comportamiento ante fallos |
|---|---|---|---|---|
| **IdentityActor** | Emitir y renovar JWT HS256; estado de agentes | SQLite (`identity.db`) | Llamada de actor por nombre | La identidad de los agentes sobrevive al reinicio (disco); es punto único del servicio de identidad |
| **RegistryNodeActor** ×3 | Entradas de capacidad, leases, descubrimiento | Memoria (volátil) | Llamada de actor; gossip push-pull cada 1 s; validación JWT local | Reconstrucción por gossip desde un par y por re-publicación de los agentes ante renew NOT_FOUND (EXP-2) |
| **BrokerService** | Colas at-least-once `cap.*`, `reply.*`, `dlq.*` | SQLite (`broker.db`) | publish/consume/ack/nack; visibility timeout 30 s; reaper cada 2 s; DLQ tras 3 fallos | Los mensajes sobreviven en disco; el reaper recupera los en vuelo (EXP-3) |
| **OrchestratorActor** | Tareas, pasos, historial append-only; única capa de reintento de pasos | SQLite (`orchestrator.db`) | RegistryClient (discover) + MessageBus (ejecución del paso, max_retries=0) | `recover_pending_tasks` reasigna pasos RUNNING al arrancar; 3 intentos con la misma idempotency_key y luego FAILED explícito |
| **BaseAgent + AgentRunner** | Servir capacidades; ciclo de 5 s (heartbeat + renew); escalera de recuperación | Identidad JSON local (`data/agents/*.json`) | `handle()` sobre MessageBus; Reject para rechazar | Serving independiente del registro; renew NOT_FOUND → re-publicar; heartbeat AUTH_ERROR → re-registrar con identidad nueva (observado en producción, EXP-4 piloto) |
| **PlatformClient** | Fachada del contrato para clientes externos | Sin estado | Delegación a los clientes de servicios | Los PlatformError de los servicios viajan sin transformar |

Tipos de comunicación (rotulados en el diagrama): llamada a actor por nombre con re-resolución
ante muerte del actor (`ray_support.call_async`), gossip de estado completo con fusión LWW,
lectura/escritura SQLite por servicio, y publicación/consumo en colas del broker.

## 3. Recorrido end-to-end: `workflow.echo_math`

El flujo completo del tema, trazado de punta a punta (evidencia: escenario S7 de
`docs/evidence/demo_20261201_040823.jsonl`; secuencia de eventos afirmada en E2E-7):

1. **Solicitud:** un cliente envía `request(workflow.echo_math, {text, a, b, k})` al broker
   (cola `cap.workflow.echo_math`) y espera en `reply.<client_id>`.
2. **Validación y creación:** el WorkflowAgent valida la entrada (rechazo VALIDATION_ERROR sin
   crear tarea si falta algo) y llama `create_task(workflow=...)` al orquestador, que persiste
   la tarea en CREATED con sus 3 pasos PENDING y el evento `TASK_CREATED`.
3. **Paso 1 — echo.text:** el bucle del orquestador descubre una instancia viva (RegistryClient
   → registro), marca RUNNING (`STEP_STARTED`), publica el request en `cap.echo.text` con
   `idempotency_key = {task_id}:{step_id}` y espera la respuesta en `reply.orchestrator`; el
   EchoAgent responde, el orquestador persiste DONE con la salida (`STEP_DONE`).
4. **Paso 2 — math.add:** igual, con entrada resuelta por input_map desde el input de la tarea.
5. **Paso 3 — math.mul:** entrada desde el output del paso 1 (`$steps.1.result`); al DONE del
   tercer paso, la tarea pasa COMPLETED (`TASK_COMPLETED`) con el output del último paso.
6. **Respuesta al cliente:** el WorkflowAgent hace `wait_task` y devuelve
   `{"result": (a+b)*k}` como payload de respuesta en la cola de reply del cliente.

Duración observada del flujo completo: ~4–8 s (tick del orquestador 1 s + sondeo del bus 0.4 s
por paso). Ante la muerte del servidor de un paso a mitad del flujo, el intento en curso agota
su timeout (10 s), el paso vuelve a PENDING (`STEP_RETRY`) y el siguiente intento lo completa —
con la misma idempotency_key, de modo que una reentrega tardía no re-ejecuta el paso (EXP-3,
E2E-6).

## 4. Modelo de confianza

- **Qué se autentica:** las mutaciones del registro (publish/renew/withdraw) con JWT HS256
  firmado por identity; cada nodo valida firma, expiración y que el `agent_id` del token
  coincida con el de la operación, localmente y sin red. El heartbeat valida además que el
  agente exista y esté activo (verificación fuerte con estado).
- **Qué no se autentica:** broker y orquestador aceptan mensajes de cualquier proceso del
  clúster; no hay autenticación de productores en las colas. Ray tampoco autentica a los
  procesos del clúster.
- **Secreto:** `JWT_SECRET` compartido vía `.env` (HS256). Su compromiso compromete toda la
  identidad del sistema.
- **Amenazas abiertas (observadas, no mitigadas):**
  - *Replay (F21):* sin nonce, un publish válido capturado puede reaplicarse tras un withdraw
    mientras el token siga vigente (E2E-9: aceptado y visible de nuevo).
  - *Token vigente tras desactivar:* el registro valida el token sin consultar el estado de
    identidad; un agente desactivado puede seguir publicando hasta la expiración del token
    (hasta 1 h).
  - *Suplantación en colas:* cualquier proceso del clúster puede publicar en `cap.*` o
    `reply.*` suplantando un remitente.

## 5. Límites conocidos (con su efecto observable)

1. **identity, broker y orchestrator son actores únicos** → su caída interrumpe identidad,
   entrega o ejecución de tareas hasta relanzarse; las tareas en curso se reanudan al volver.
2. **El registro no persiste estado** → si los tres nodos caen a la vez, el estado se pierde;
   los agentes vivos lo reconstruyen automáticamente re-publicando (EXP-2, EXP-4).
3. **Caché de idempotencia por proceso** → una reentrega a un consumidor con caché fría
   re-ejecuta el handler (medido: ~7 s adicionales, EXP-3 corrida B).
4. **Republicación de respuestas cacheadas reutiliza message_id** → el broker colapsa las filas
   de ambas publicaciones (INSERT OR REPLACE), incluido su estado de ack; benigno para la
   entrega (matching por correlation_id), degrada la auditoría del log de respuestas y en una
   ventana estrecha podría sobrescribir una respuesta no consumida (hallazgo de EXP-3).
5. **Token vigente en el registro tras desactivar** → el agente desactivado puede seguir
   mutando el registro hasta la expiración del token (F20/F21, E2E-9).
6. **Sin nonce** → replay de mutaciones capturadas dentro del TTL del token.
7. **Descubrimiento eventualmente consistente** → un publish en un nodo tarda ~1–2 rondas de
   gossip (1–2 s) en ser visible desde otro nodo.
8. **create_task no es idempotente** → los reintentos del bus sobre workflow.echo_math crean
   tareas adicionales (comportamiento observado en pruebas unitarias).
9. **Arranque del serving no instantáneo** → un agente recién lanzado tarda ~1.5 s en atender
   su primer mensaje (EXP-4 fase C, calibración).
10. **TTL de identidad de 1 h sin renovación** → la identidad queda inutilizable y el agente
    se re-registra con agent_id nuevo (escalera observada en producción).
11. **Validación de entrada por agente** → la plataforma no ejecuta JSON Schema; un payload
    inválido produce el rechazo que cada agente decida (o un INTERNAL_ERROR si no valida).

## 6. Verificación

- 172 pruebas públicas deterministas (155 unitarias sin Ray + 17 E2E contra el stack real),
  vía `make test`.
- Cuatro experimentos formales con predicción pre-registrada y evidencia estructurada
  (`docs/experiments/`, `docs/evidence/`).
- Demo de los 9 escenarios del proyecto: `make demo`.