# Contrato de comportamiento — Plataforma Distribuida de Agentes y Capacidades

**Congelado a partir de esta versión (2026-12-01).** El contrato se mantiene estable durante
las fases siguientes del proyecto; cualquier cambio posterior se acompaña de su justificación
en el mensaje de commit correspondiente. La arquitectura interna que lo implementa se describe
en [architecture.md](architecture.md); este documento define solo comportamiento observable.

Convención de nombres: los literales del sistema (colas, códigos, estados, campos) se escriben
en su forma exacta del código.

---

## 1. Modelo de identidad

- Todo agente obtiene una identidad registrada: `agent_id` (UUIDv7, global y persistente),
  un token (JWT firmado, válido 1 h) y su expiración.
- La identidad de un agente sobrevive a reinicios del agente y de la plataforma: el par
  (agente, token) se conserva localmente y el token se renueva llamando a `heartbeat`.
- Un token renovado no invalida los anteriores mientras no expiren.
- Cada *instancia* de agente (proceso) genera un `instance_id` propio y efímero; la identidad
  es por tipo de agente, no por proceso.
- Si un token expira sin renovarse (más de 1 h), la identidad queda inutilizable: el agente se
  registra de nuevo y obtiene un `agent_id` nuevo.

## 2. Operaciones

### 2.1 Identidad

**`register_agent(name) -> {agent_id, token, expires_at}`**
- Crea una identidad nueva y devuelve su credencial.
- Errores: ninguno (siempre crea una identidad nueva; sin deduplicación por nombre — el nombre
  es etiqueta de auditoría).
- Garantía: la identidad queda persistida antes de retornar; sobrevive a reinicios.

**`heartbeat(agent_id, token) -> {token, expires_at}`**
- Renueva la credencial de un agente activo.
- Errores: `AUTH_ERROR` si el token es inválido o expirado, si no corresponde al `agent_id`
  indicado, o si el agente está desactivado o no existe.
- Garantía: devuelve un token nuevo con 1 h adicionales; el anterior sigue verificando hasta
  su expiración original.

**`deactivate_agent(agent_id)`**
- Desactiva un agente: su heartbeat pasa a rechazarse.
- Errores: `NOT_FOUND` si el agente no existe.
- Límite observable: el token emitido sigue siendo válido para las operaciones de registro
  hasta su expiración natural (la validación del registro no consulta el estado de identidad).

### 2.2 Registro de capacidades

Las mutaciones requieren token. El estado se replica en tres nodos por gossip (estado
completo, fusión por última escritura); el cliente rota entre nodos y conmuta ante fallos de
infraestructura.

**`publish_capability(token, agent_id, capability, instance_id)`**
- Anuncia una capacidad del agente. `capability` es una especificación completa:
  `{capability_id, name, version, description, inputs, outputs, tags, constraints}`.
- Errores: `AUTH_ERROR` (token inválido, expirado o de otro agente).
- Garantías: crea o reemplaza la entrada del par (agent_id, capability_id) con un lease de
  15 s; la instancia más reciente que publica es la visible en el descubrimiento; visible en
  los tres nodos tras la convergencia del gossip (≤ ~2 s).

**`renew_lease(token, agent_id, load=0.0)`**
- Renueva el lease de todas las capacidades vivas del agente y actualiza su carga reportada
  (`load`, informativa, entre 0 y 1).
- Errores: `AUTH_ERROR`; `NOT_FOUND` si el agente no tiene ninguna entrada viva — **es la
  señal oficial para volver a publicar** (un cliente de registro nunca conmuta de nodo ante
  NOT_FOUND).
- Límite observable: renew sobre una entrada ya vencida responde NOT_FOUND; la entrada
  desaparece del descubrimiento a los 15 s de su última renovación y se purga a los ~30 s.

**`withdraw_capability(token, agent_id, capability_id)`**
- Retira una capacidad. Idempotente: repetirlo no falla.
- Errores: `AUTH_ERROR`.
- Límite observable: la entrada desaparece del descubrimiento cuando su lease vence (≤ 15 s),
  no inmediatamente; una copia ya replicada no se borra, simplemente caduca.

**`discover(query) -> [Match]`**
- Consulta por capacidad. `query = {capability, version?, tags?, max_results=5}`;
  `Match = {agent_id, instance_id, capability_id, version, lease_expires_at, load}`.
- Filtros: capacidad exacta; solo entradas con lease vigente; versión exacta si se indica;
  todas las tags del query presentes en la entrada (conjunción). Orden: lease restante
  descendente, luego carga ascendente; truncado a `max_results`. Sin autenticación (lectura).
- Errores: ninguno previsto (una lista vacía es una respuesta válida).
- **No-garantía:** lectura eventualmente consistente — puede reflejar con 1–2 s de retraso una
  publicación recibida por otro nodo.

**`get_registry_state(node)`** — operación de diagnóstico: devuelve el estado crudo de un nodo
de registro (entradas con sus leases, cargas y origen). Sin garantías de formato estable más
allá del uso en verificación.

### 2.3 Mensajería

Toda comunicación atraviesa colas durables del broker con entrega **at-least-once**:
`cap.{capability}` (solicitudes), `reply.{client_id|agent_id|orchestrator}` (respuestas),
`dlq.{capability}` (descartes tras agotar reentregas).

**`request(capability, payload, timeout_s=10, idempotency_key?) -> Envelope`**
- Envía una solicitud y devuelve el Envelope de respuesta (response o reject). Nunca lanza por
  un reject.
- Semántica de reintentos del cliente (1 intento + 3 por defecto, esperas de 0.1/0.5/2.0 s,
  siempre con la misma idempotency_key):
  - reject no retryable → se devuelve en el primer intento, sin reenviar;
  - reject retryable → se reintenta; agotados los reintentos se devuelve el último reject;
  - sin respuesta en ningún intento → error `REQUEST_FAILED`.
- Errores: `REQUEST_FAILED`.
- Garantía de entrega: at-least-once — un consumidor muerto no pierde el mensaje; se reentrega
  tras el visibility timeout. Consecuencia: el receptor puede procesar una solicitud más de
  una vez; la idempotencia por clave es lo que evita efectos duplicados
  ([ver §4](#4-idempotencia-del-receptor)).

**Servir una capacidad** (lado agente): el agente declara sus capacidades y consume su cola.
Por cada solicitud recibe `(capability_id, payload, envelope)` y devuelve un dict de salida,
que la plataforma publica como response en la cola de reply del solicitante. Para rechazar,
el agente lanza un reject tipado (tabla
[§5](#5-códigos-de-rechazo-payload-de-reject)); una excepción no prevista produce
`INTERNAL_ERROR` (no retryable) sin reentrega. La sobrecarga se comunica antes de ejecutar:
si el agente alcanzó su `max_concurrency`, responde reject `OVERLOADED` retryable sin ejecutar.
**Garantía:** un paso se marca DONE solo con respuesta real recibida; jamás se simula éxito.

**`send_event(capability, name, data)`** — publicación de un evento sin respuesta esperada
(fuego-y-olvido sobre la cola `cap.{capability}`, con la misma entrega at-least-once del
broker).

### 2.4 Tareas

Una tarea es un flujo de pasos encadenados ejecutado por la plataforma, con estado e historial
persistentes. La tarea continúa aunque el cliente se desconecte.

**`create_task(steps | workflow, input_data, flow_id) -> task_id`**
- Crea la tarea en CREATED con sus pasos PENDING y el evento `TASK_CREATED`; su ejecución
  comienza de forma independiente del cliente. `steps` admite una lista de capacidades o de
  especificaciones por paso (con `input` propio y/o `input_map`); `workflow` nombra una
  plantilla registrada (`workflow.echo_math`: echo.text → math.add → math.mul, con
  entrada por `input_map`).
- Errores: `INVALID_PAYLOAD` (pasos malformados), `NOT_FOUND` (plantilla desconocida),
  `VALIDATION_ERROR` (referencia de input_map inválida o sin valor).
- **No-garantía:** la creación no es idempotente — repetir la llamada crea otra tarea.

**`get_task(task_id) -> Task`** — devuelve `{task_id, flow_id, state, input, output, steps[],
task_events[]}`. Error: `NOT_FOUND`.

**`wait_task(task_id, timeout_s=60) -> Task`** — espera hasta un estado terminal y devuelve la
tarea completa. Errores: `NOT_FOUND`; `REQUEST_TIMEOUT` si no alcanza estado terminal en el
plazo.

**`list_tasks(state?) -> [Task]`** — lista filtrable por estado.

**`cancel_task(task_id)`** — cancelación al mejor esfuerzo; sobre una tarea terminal es un
no-op silencioso. Error: `NOT_FOUND`.

**Garantías de ejecución de tareas:**
- Persistencia completa: tarea, pasos e historial sobreviven al reinicio de la plataforma; los
  pasos en ejecución se reasignan (evento STEP_REASSIGNED, misma idempotency_key) y las tareas
  no terminales se reanudan.
- El orquestador es la única capa de reintento de un paso: hasta 3 intentos con la misma
  idempotency_key (esperas de 1/2/4 s); `VALIDATION_ERROR` no se reintenta; agotados los
  intentos, paso y tarea pasan a FAILED con el error registrado.
- Un paso solo pasa a DONE con una respuesta real; jamás se marca éxito simulado.
- Si no hay instancia viva para la capacidad del paso, no se publica mensaje y el intento
  registra UNAVAILABLE.

## 3. Formato de mensajes (Envelope v1)

Todo mensaje en cola es un objeto JSON con exactamente estos campos:

| Campo | Tipo | Regla |
|---|---|---|
| `v` | 1 | versión del formato |
| `message_id` | uuid | único por mensaje |
| `correlation_id` | uuid | en request: = message_id; en response/reject: copia el del request |
| `idempotency_key` | string | estable entre reintentos del mismo request |
| `type` | request / response / reject / event | |
| `from_agent_id` | id o "orchestrator" | remitente |
| `to_capability` | id o null | destino en request/event; null en response/reject |
| `reply_to` | cola o null | solo en request: cola donde se espera la respuesta |
| `task_id`, `step_id` | id o null | contexto de tarea si existe |
| `timeout_ms` | entero o null | solo en request (10 000 por defecto) |
| `timestamp` | ISO-8601 UTC | |
| `payload` | objeto | request: entrada; response: salida; reject: `{code, details, retryable}`; event: `{name, data}` |

Contenido de las colas de respuesta: la respuesta de un paso de tarea llega a
`reply.orchestrator`; la de un request de cliente, a `reply.{client_id}`.

## 4. Idempotencia del receptor

- Clave: `idempotency_key` del request. En reintentos de cliente y en pasos de orquestador la
  clave es estable, de modo que una reentrega no duplica efectos.
- **Alcance:** la caché de respuestas vive en el proceso que sirve la capacidad, con TTL de
  5 min. Dos reentregas al mismo proceso con la misma clave se responden de la caché sin
  re-ejecutar; una reentrega a un proceso nuevo (caché fría) se re-ejecuta. Los rejects no
  retryable se cachean; los retryable no, para permitir el reintento efectivo.
- Durante la ejecución, una segunda entrega con la misma clave espera el resultado compartido
  en lugar de ejecutar en paralelo.
- Límite observable (EXP-3): tras un crash del consumidor, la reentrega se absorbe si el
  reemplazo conserva el proceso y su caché; se re-ejecuta si el proceso cambió.

## 5. Códigos de rechazo (payload de reject)

| Código | Reintento por defecto | Significado |
|---|---|---|
| `NOT_COMPETENT` | No | el agente no sabe atender esa solicitud |
| `OVERLOADED` | Sí | max_concurrency alcanzado |
| `UNAVAILABLE` | Sí | agente cerrándose o no disponible |
| `VALIDATION_ERROR` | No | el payload no cumple el contrato de la capacidad |
| `INVALID_PAYLOAD` | No | mensaje malformado |
| `UNAUTHORIZED` | No | credencial insuficiente |
| `NOT_FOUND` | No | recurso inexistente |
| `CANCELLED` | No | operación cancelada |
| `TIMEOUT` | Sí | sin respuesta dentro del plazo |
| `INTERNAL_ERROR` | No | fallo no previsto al procesar la solicitud |

El campo `retryable` del payload decide el reintento; si falta, se aplica la columna anterior.

Errores de API (fuera de rejects, viajan como errores de operación): `AUTH_ERROR`,
`NOT_FOUND`, `INVALID_PAYLOAD`, `INVALID_TRANSITION`, `REQUEST_FAILED`, `REQUEST_TIMEOUT`,
`BROKER_UNAVAILABLE`, `REGISTRY_UNAVAILABLE`.

## 6. Estados y eventos de tarea

**Estados de tarea:** `CREATED → RUNNING → WAITING → COMPLETED`;
`CREATED | RUNNING | WAITING → FAILED | CANCELLED`. COMPLETED, FAILED y CANCELLED son
terminales (ninguna transición sale de ellos).

**Estados de paso:** `PENDING → RUNNING → DONE`; `PENDING | RUNNING → FAILED` (FAILED solo
tras agotar los 3 intentos); `RUNNING → PENDING` (reintento).

**Historial append-only por tarea** (orden de aparición garantizado):
`TASK_CREATED`, `STEP_STARTED` (intento 1), `STEP_RETRY` (intento fallido reanudable),
`STEP_REASSIGNED` (reintento lanzado o paso recuperado tras un reinicio), `STEP_DONE`,
`TASK_COMPLETED` / `TASK_FAILED` / `TASK_CANCELLED`. Cada evento incluye timestamp y payload
(paso, intento, idempotency_key, error o salida según el tipo).

## 7. Entrega, colas y tiempos

| Parámetro | Valor | Efecto observable |
|---|---|---|
| Visibility timeout | 30 s | un mensaje consumido sin ack reaparece para reentrega a los ~30 s |
| Reentregas máximas | 3 | a la tercera entrega fallida el mensaje pasa a `dlq.{capability}` |
| Ciclo del reaper | 2 s | las reentregas por timeout ocurren con granularidad de 2 s |
| Lease de capacidad | 15 s | una capacidad sin renovar deja de descubrirse a los 15 s |
| Purga de entradas | cada 30 s | las entradas vencidas desaparecen del estado en el siguiente ciclo |
| Gossip | 1 s | lag de replicación entre nodos: 1–2 s |
| Sondeo de consumidores | 0.4 s | latencia mínima adicional por salto de cola |
| Esperas de reintento de paso | 1/2/4 s | separación entre intentos del orquestador |
| Sondeo de espera de tarea | 0.5 s | granularidad de wait_task |

Garantía de orden: los eventos de una tarea están ordenados por aparición; no hay orden
garantizado entre mensajes de colas distintas ni entre tareas concurrentes.

## 8. Resumen de garantías y no-garantías

**Garantías:** identidad persistente; entrega at-least-once; rechazos explícitos tipados con
semántica de reintento definida; idempotencia por clave en el receptor (dentro de su alcance);
descubrimiento con leases y tolerante al fallo de un nodo de registro; tareas durables con
historial ordenado y reanudación tras reinicio; reemplazo de instancias sin perder el flujo;
éxito solo con respuesta real.

**No-garantías declaradas:** descubrimiento inmediatamente consistente; idempotencia que
sobreviva al proceso (caché en memoria); unicidad de creación de tareas; autenticación de
productores en colas; revocación inmediata de tokens en el registro tras desactivar;
protección contra replay. Los límites conocidos con su efecto observable están detallados en
[architecture.md §5](architecture.md#5-límites-conocidos-con-su-efecto-observable).