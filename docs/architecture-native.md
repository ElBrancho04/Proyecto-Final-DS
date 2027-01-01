# Arquitectura nativa — Plataforma Distribuida de Agentes y Capacidades (Fase 2)

Proyecto final de Sistemas Distribuidos (MatCom, UH), equipo T25, tema P06.

Este documento describe cómo funciona la plataforma sin Ray. El contrato externo
([contract.md](contract.md)) es el mismo de la Fase 1; lo que se reemplaza es la
infraestructura que lo implementa. En la Fase 1, Ray nos daba procesos, nombres de actores,
llamadas remotas y detección de procesos muertos ([ray-dependency-map.md](ray-dependency-map.md)).
Ahora cada una de esas piezas es código nuestro. Las decisiones, con las alternativas que
descartamos, están en [adr.md](adr.md).

El documento describe el sistema que defenderemos en el examen. Lo que ya está implementado y
lo que falta se resume al final, en [Estado de implementación](#estado-de-implementación).

## 1. Servicio y garantías

La plataforma le da a agentes deterministas identidad, descubrimiento por capacidades,
mensajería con rechazos explícitos y ejecución durable de tareas de varios pasos, y sigue
funcionando cuando fallan algunos de sus componentes.

Tiene dos tipos de cliente. Las aplicaciones externas y las herramientas de verificación usan
`PlatformClient` para registrar agentes, descubrir capacidades, enviar solicitudes y manejar
tareas. Los agentes se construyen sobre `BaseAgent` y `MessageBus`, publican sus capacidades y
atienden las solicitudes que les llegan por su cola. Ninguno de los dos conoce la topología
interna: el SDK lee las direcciones de `config/topology.json` y, si una réplica no responde,
prueba con la siguiente.

Las operaciones, con sus entradas, salidas y errores, están en contract.md §2 y no cambian:
`register_agent`, `heartbeat`, `deactivate_agent`, `publish_capability`, `renew_lease`,
`withdraw_capability`, `discover`, `request`, `send_event`, `create_task`, `get_task`,
`wait_task`, `list_tasks` y `cancel_task`. Esta sección describe las garantías de sistema, es
decir, lo que se cumple aunque haya fallos.

Mantenemos las siete garantías de la Fase 1:

1. El `agent_id` de un agente sobrevive a su reinicio y al de la plataforma.
2. Las capacidades se descubren por nombre, versión y tags, y una capacidad sin renovar deja
   de aparecer a los 15 s (lease).
3. Los mensajes se entregan al menos una vez (at-least-once). Si un consumidor muere sin hacer
   ack, el mensaje reaparece a los 30 s; a la tercera entrega fallida va a `dlq.{capability}`.
   La caché de idempotencia del agente evita repetir el efecto cuando la reentrega llega al
   mismo proceso.
4. Si muere la instancia que ejecutaba un paso, el orquestador lo reasigna con la misma
   `idempotency_key` y la tarea termina.
5. Las tareas, sus pasos y su historial se conservan, y la ejecución se reanuda tras un fallo.
6. Toda solicitud atendida recibe una respuesta o un rechazo tipado, y los reintentos están
   acotados (1 + 3 en el bus, 3 por paso en el orquestador).
7. El registro no es punto único de fallo.

Y añadimos dos que la Fase 1 no tenía:

8. **Durabilidad al confirmar.** Mientras haya al menos dos réplicas vivas de un servicio,
   cuando `publish`, `create_task` o `register_agent` responden OK el cambio ya está escrito
   en el primario y en todos los standbys conectados: el primario no responde hasta recibir
   su ack (replicación sincrónica). Si queda una sola réplica viva, sigue aceptando
   escrituras, pero entonces el dato solo está en su disco local hasta que vuelva otra
   réplica y se sincronice. Lo registramos en el log (`REPLICATION_SOLO`) y lo informa el
   health del servicio, para que no sea un estado silencioso.
9. **Tolerancia a dos fallos simultáneos.** El sistema sigue atendiendo al cliente y se
   recupera solo si caen dos procesos, dos nodos, o un proceso y un nodo. Para eso cada
   servicio con estado (identidad, broker y orquestador) tiene tres réplicas, una por nodo:
   un primario y dos standbys. El registro ya tenía tres nodos. La sección 5 recorre todos
   los pares de fallos.

En el plan original usábamos pares (un primario y un standby). Lo cambiamos al revisar la
garantía 9: con dos réplicas, si caen las dos copias de un mismo servicio, o los dos nodos que
las alojan, el servicio desaparece, y eso son solo dos fallos. Con tres réplicas siempre queda
una.

### Lo que no garantizamos

Seguimos sin garantizar lo que contract.md §8 declara como no-garantía: descubrimiento
inmediatamente consistente, idempotencia que sobreviva al proceso, unicidad al crear tareas,
autenticación de productores en las colas, revocación inmediata de tokens y protección contra
replay.

La arquitectura nativa agrega un límite que asumimos a propósito, y que afecta a las
particiones de red. Cuando una réplica deja de ver a las demás no puede saber si murieron o si
la red se cortó. Como la garantía 9 exige seguir funcionando con una sola réplica viva,
elegimos disponibilidad: ambos lados de una partición pueden seguir aceptando escrituras.

Un ejemplo con el broker. La red aísla `node1`, donde está el primario. Los standbys de
`node2` y `node3` dejan de recibir su heartbeat y uno de ellos se promueve con término 2. El
primario de `node1` pierde a sus dos standbys, pasa a `REPLICATION_SOLO` y sigue atendiendo a
los clientes que todavía lo alcanzan. Durante todo el corte hay dos primarios, cada uno con su
propia historia. Cuando la red vuelve, el primario antiguo se conecta, ve el término 2, se
degrada y reemplaza su estado por el snapshot del primario nuevo. **Las escrituras que el lado
aislado confirmó durante el corte se descartan**: un mensaje publicado allí se pierde y una
tarea creada allí desaparece. No es silencioso: antes de reemplazar su estado, la réplica
registra el evento `REPLICATION_DIVERGED` con cuántas escrituras descarta, y el modo
`REPLICATION_SOLO` ya estaba visible en su health durante el corte. Qué lado gana no depende
del tamaño de cada lado, sino del término: gana el que promovió, es decir, el que tiene el
término mayor.

El número de término es lo que impide que esto se extienda: cualquier réplica que vea un
término mayor deja de actuar como primaria en cuanto recibe un mensaje con él (fencing).
Evitar del todo los dos primarios exige mayoría: un protocolo de consenso como Raft solo deja
escribir al lado que tiene más de la mitad de las réplicas. Con tres réplicas eso tolera un
solo fallo por servicio, y para tolerar dos harían falta cinco. Preferimos tres réplicas y
declarar esta pérdida. Aunque todo corre en un solo host, Docker permite cortar la red de un
contenedor (`docker network disconnect`), así que este escenario se puede provocar y
medir en la campaña de la Fase 3.

## 2. Arquitectura sin Ray

![Diagrama de la arquitectura nativa](architecture-native.png)

Los números de las flechas corresponden a los cuatro caminos de comunicación descritos más
abajo. En el diagrama los primarios están en `node1`, que es como arranca el sistema; después
de un fallo el primario de cada servicio puede quedar en cualquier nodo. Para no saturar el
dibujo, el gossip entre `registry-1` y `registry-3` y las llamadas de los agentes a identity y
al registro solo se muestran en `node1`.

### Nodos y procesos

El despliegue tiene tres nodos. Cada nodo es un contenedor Docker con IP fija dentro de una
misma red (`p06net`, 172.28.0.0/24): `node1` (.11), `node2` (.12) y `node3` (.13). Los
contenedores se crean con `docker run` desde el Makefile; no usamos docker-compose ni el DNS
interno de Docker, porque las direcciones vienen de nuestra topología.

Todos los nodos corren los mismos procesos, cada uno con `python -m <módulo>`:

| Proceso | Puerto | Puerto mirror | Uno por nodo |
|---|---|---|---|
| Supervisor del nodo | 7050 | — | proceso principal del contenedor |
| Réplica de identity | 7001 | 7101 | sí (3 réplicas en total) |
| Nodo de registro | 7011 | — | sí (3 nodos en total) |
| Réplica del broker | 7021 | 7121 | sí (3 réplicas en total) |
| Réplica del orquestador | 7031 | 7131 | sí (3 réplicas en total) |
| Agentes base: echo, math, workflow | — | — | una instancia de cada tipo |

Los agentes de prueba (reject, slow, failover) no corren siempre; los lanzan las pruebas por
la API del supervisor del nodo que elijan.

Cada nodo tiene su propio directorio de datos (`/app/data`, en un volumen Docker por nodo):
las bases SQLite de sus réplicas, sus archivos de término y las identidades de sus agentes.
Ningún dato se comparte entre nodos; lo único que los une es la red.

La regla que sostiene la tolerancia a fallos es que **cada nodo aloja exactamente una réplica
de cada servicio**. Perder un nodo cuesta una réplica de cada servicio, nunca un servicio
entero.

### Caminos de comunicación

Todo viaja por TCP con el mismo formato: un objeto JSON por línea (NDJSON). Hay cuatro
caminos:

1. **RPC cliente → servicio.** El SDK (en un cliente externo o en un agente) llama a un
   servicio: pregunta, respuesta, con un `id` de correlación y un timeout por operación.
   Es el camino de todas las operaciones del contrato.
2. **Mirror primario → standbys.** Cada réplica primaria mantiene una conexión TCP
   persistente con cada standby de su servicio, por el puerto mirror. Por ella viajan las
   mutaciones replicadas, los heartbeats y los snapshots.
3. **Gossip entre nodos de registro.** Cada segundo, un nodo de registro elige otro al azar
   e intercambia su estado completo (pull y luego push) por RPC.
4. **Supervisor → procesos de su nodo.** Lanza procesos hijos y consulta su `health` por RPC
   local. Su API de administración (lanzar o matar agentes, estado) también es RPC.

Las colas no son un camino aparte: un agente publica y consume mensajes llamando por RPC al
broker primario (camino 1).

### Qué hacía Ray y quién lo hace ahora

| Responsabilidad que tenía Ray | Quién la asume | Cómo |
|---|---|---|
| Lanzar un proceso por servicio y por agente | Supervisor de cada nodo | `subprocess.Popen` de cada módulo según la topología del nodo |
| Encontrar un servicio por su nombre (`ray.get_actor`) | Topología estática + `FailoverRpcClient` | `config/topology.json` lista las direcciones de cada réplica; el cliente las recorre en orden |
| Llamada remota y retorno del resultado (actor + ObjectRef) | `RpcServer` / `RpcClient` (`common/transport.py`) | NDJSON sobre TCP con id de correlación; sin object store: los resultados viajan en la respuesta o se guardan con un id (tareas) |
| Detectar que un proceso murió (`ActorDiedError`) | Cliente RPC, réplica standby y supervisor | Error de conexión o timeout en el cliente; falta de heartbeat en el mirror (3 s) en el standby; `poll()` del proceso hijo y health en el supervisor |
| Mantener vivos los servicios (actores detached) | Supervisor del nodo | Relanza todo proceso de servicio que muere; los agentes según la política con que se lanzaron |
| Recuperar un servicio caído (antes: relanzar el actor único) | Replicación primario-backup (`common/replication.py`) | Un standby se promueve y sigue atendiendo con el estado replicado |
| Colocar procesos en el clúster (scheduling) | Nadie: colocación fija | Cada nodo corre el mismo conjunto de procesos; no hace falta decidir dónde |
| Panel de observabilidad | Logs JSON + `health` + `supervisor status` | Cada proceso escribe eventos JSON a stdout; `status` lista pids, roles y términos |

Lo que Ray nunca hizo (colas at-least-once, leases, idempotencia, orquestación, identidad)
sigue siendo el mismo código de la Fase 1, ahora detrás de servidores TCP.

## 3. Perfil de cada componente

Para cada componente indicamos responsabilidad, ubicación, entradas y salidas, estado,
dependencias y protocolo, y después cómo decide, por qué lo diseñamos así y qué hace ante su
propio fallo o el de una dependencia.

### 3.1 Transporte RPC (`common/transport.py`)

- **Responsabilidad:** mover peticiones y respuestas entre procesos.
- **Ubicación:** biblioteca usada por todos los procesos.
- **Entradas y salidas:** `{"id", "method", "args"}` → `{"id", "result"}` o
  `{"id", "error": {"code", "details"}}`, un JSON por línea.
- **Estado:** solo conexiones abiertas y peticiones en vuelo; nada persistente.
- **Dependencias:** ninguna (asyncio de la biblioteca estándar).
- **Protocolo:** TCP + NDJSON. `RpcServer` despacha cada método a su handler y convierte un
  `PlatformError` en respuesta de error. `RpcClient` multiplexa llamadas concurrentes sobre
  una conexión usando el `id`. `FailoverRpcClient` recorre una lista de direcciones.

Cómo decide: `FailoverRpcClient` pasa a la siguiente dirección cuando hay un error de
transporte (conexión rechazada o cortada, timeout) o cuando el servidor responde `UNAVAILABLE`,
que es lo que contesta un standby o un primario degradado. Cualquier otro error (`NOT_FOUND`,
`AUTH_ERROR`…) es una respuesta definitiva de la aplicación y se devuelve sin probar otra
réplica. Si fallan todas, devuelve `REQUEST_FAILED`.

Reintentos: solo se repite automáticamente lo que sabemos que no llegó a ejecutarse
(conexión rechazada o `UNAVAILABLE`, que se responde antes de tocar el estado). Un timeout es
ambiguo (la operación pudo aplicarse), así que no se repite en esta capa: sube al llamante,
y ahí se aplican los reintentos del contrato, que van siempre con la misma `idempotency_key`.
Durante una promoción (unos 3-4 s) los clientes reintentan `UNAVAILABLE` con esperas cortas
durante una ventana de failover de 8 s antes de rendirse.

Por qué: NDJSON es fácil de depurar con `nc` y no necesita librerías; elegimos TCP crudo en
vez de HTTP o gRPC para que el failover, los timeouts y la reconexión sean visibles en nuestro
código y no queden dentro de un framework.

Fallos: el transporte no tiene estado que perder. Si se cae el otro extremo, las llamadas en
vuelo de esa conexión terminan con error y la siguiente llamada abre una conexión nueva; si
la dirección sigue sin responder, el `FailoverRpcClient` prueba la siguiente réplica.

### 3.2 Topología (`common/topology.py`, `config/topology.json`)

- **Responsabilidad:** decirle a cada proceso dónde están los demás.
- **Ubicación:** archivo de configuración, igual en los tres nodos.
- **Entradas y salidas:** rol → lista ordenada de `(host, puerto)`, una entrada por réplica.
- **Estado:** ninguno en ejecución; se lee al arrancar (se puede cambiar con `TOPOLOGY_FILE`).
- **Dependencias:** ninguna.
- **Protocolo:** ninguno en ejecución: es un archivo JSON que cada proceso lee al arrancar.

Por qué es estática: el conjunto de servicios internos es fijo (cuatro servicios, tres
réplicas cada uno), así que no hay nada que descubrir. Un registro de servicios internos
habría necesitado, a su vez, saber dónde está ese registro. Lo que sí es dinámico, los agentes,
se descubre con el registro de capacidades, que es parte del dominio.

Cómo decide: no decide nada en ejecución. El orden de las direcciones de cada rol solo fija
en qué orden las prueba el cliente; quién es primario lo decide el nodo replicado (3.3), no
la topología.

Fallos: la topología no puede caerse porque no es un proceso. Si una dirección de la lista
no responde, la decisión de saltarla la toma el cliente (3.1). Un error en el archivo hace
que el proceso no arranque, con un mensaje explícito (`common/topology.py` valida el formato).

### 3.3 Nodo replicado (`common/replication.py`)

- **Responsabilidad:** mantener tres copias iguales del estado de un servicio y decidir qué
  réplica es la primaria.
- **Ubicación:** dentro de cada proceso de identity, broker y orquestador.
- **Entradas y salidas:** recibe del servidor `apply_mutation(método, args)`; envía y recibe
  por el mirror `MUTATION{term, seq, transition}`, `ACK{term, seq}`, `HEARTBEAT{term}`,
  `JOIN{term, seq, index}`, `WELCOME{term, snapshot}` y `STATUS`.
- **Estado:** rol (primary o standby), término (persistido en `data/<servicio>-<n>.term`
  con escritura atómica: archivo temporal + `fsync` + `rename`) y número de secuencia de la
  última mutación aplicada.
- **Dependencias:** transporte; el servicio le provee `mutate`, `apply_transition`, `snapshot`
  y `restore_snapshot`.
- **Protocolo:** replicación primario-backup sincrónica de transiciones de estado.

Cómo se replica una escritura. El primario ejecuta la mutación en su SQLite y obtiene la
*transición*: las filas resultantes con todos sus valores ya calculados (ids generados, marcas
de tiempo, `visible_at`). Envía `MUTATION` a todos los standbys conectados y espera el `ACK`
de todos (timeout de 2 s). Solo entonces responde al cliente. El standby aplica la transición
tal cual, sin volver a ejecutar la lógica. Replicamos filas y no operaciones porque las
operaciones dependen del reloj y de valores aleatorios: re-ejecutadas en otra réplica darían
otro resultado. Es la misma diferencia que hay entre la replicación por sentencias y la
replicación por filas en las bases de datos relacionales.

Si un standby no responde al `ACK` a tiempo, el primario lo desconecta y sigue con los
demás; ese standby volverá a entrar con un snapshot completo. Si un standby rechaza la
mutación porque conoce un término mayor, el primario sabe que hay otro primario más nuevo y
se degrada a standby (fencing). Si no le queda ningún standby conectado, el primario sigue
solo en modo `REPLICATION_SOLO` (garantía 8).

Cómo se elige el primario. El primario envía un heartbeat por el mirror cada 1 s. Un standby
que pasa 3 s sin noticias del primario no se promueve directamente: primero consulta al otro
standby (`STATUS`). Si el otro todavía ve al primario, no hace nada. Si ninguno lo ve, gana el
que tenga el par (término, seq) mayor, es decir, el que tiene más datos; si empatan, gana el de
índice más bajo. El ganador sube el término en uno, lo persiste y pasa a primario; el otro se
conecta a él con `JOIN`. Si el otro standby no contesta (también cayó), el que queda se
promueve solo. Como los dos standbys aplican la misma regla con la misma información, nunca
se promueven los dos. Con replicación sincrónica a todos los conectados, los dos standbys
suelen tener el mismo `seq`, y entonces decide el índice.

Reincorporación. Una réplica que arranca (o vuelve) se conecta al mirror de las otras y envía
`JOIN` con su término. Quien es primario le responde `WELCOME` con un snapshot completo del
estado y su término; la réplica reemplaza su base por el snapshot y queda como standby. Si
la que vuelve es un primario antiguo, ve un término mayor y se degrada; si aceptó escrituras
mientras estaba aislado, registra `REPLICATION_DIVERGED` con cuántas descarta (sección 1). Elegimos snapshot
completo y no replay desde un offset porque el estado de cada servicio es pequeño (filas de
agentes, mensajes y tareas de prueba) y así no hace falta guardar un log de mutaciones.

Por qué primario-backup y no consenso: con f+1 réplicas tolera f fallos (3 réplicas, 2
fallos), mientras que un protocolo de mayoría necesita 2f+1 (5 réplicas). El precio es el
límite ante particiones de la sección 1.

### 3.4 Identidad (`identity/`)

- **Responsabilidad:** crear identidades de agentes, emitir y renovar tokens JWT, desactivar
  agentes.
- **Ubicación:** una réplica por nodo, puerto 7001.
- **Entradas y salidas:** `register_agent`, `heartbeat`, `deactivate_agent`, `verify_token`,
  `get_agent`, `list_agents`, `health`.
- **Estado:** tabla de agentes en `identity-<n>.db` (agent_id UUIDv7, nombre, estado,
  fechas).
- **Dependencias:** nodo replicado; secreto `JWT_SECRET` compartido por configuración.
- **Protocolo:** RPC; las escrituras pasan por el nodo replicado.

Cómo decide: `register_agent` y `deactivate_agent` son mutaciones replicadas y solo las
atiende el primario. `heartbeat` no cambia el estado: comprueba que el agente existe y está
activo y firma un token nuevo, así que no se replica. Los tokens anteriores siguen siendo
válidos hasta su expiración, por lo que no hace falta guardar el nuevo. Las lecturas
(`get_agent`, `list_agents`, `heartbeat`) puede atenderlas cualquier réplica: como la
replicación es sincrónica, un standby conectado ya tiene toda escritura confirmada. El
registro no llama a identity para verificar tokens: lo hace localmente (ver 3.5).

Fallos: si cae el primario, durante la promoción (unos 3-4 s) los registros y
desactivaciones reciben `UNAVAILABLE` y el SDK reintenta. Los agentes ya registrados no lo notan:
su token dura 1 h y el heartbeat se repite cada 5 s.

Por qué replicarlo con un primario: si cada réplica creara identidades por su cuenta, un
`deactivate_agent` en una réplica no se vería en las otras y un agente desactivado podría
seguir renovando su token. Con un primario hay un solo orden de altas y bajas.

### 3.5 Registro de capacidades (`registry/`)

- **Responsabilidad:** guardar qué agente ofrece qué capacidad y responder `discover`.
- **Ubicación:** un nodo de registro por nodo, puerto 7011.
- **Entradas y salidas:** `publish_capability`, `renew_lease`, `withdraw_capability`,
  `discover`, `get_state`, `merge`, `health`.
- **Estado:** en memoria: entradas por (agent_id, capability_id) con lease de 15 s, carga e
  instancia; cada entrada lleva su marca de tiempo de escritura.
- **Dependencias:** los otros dos nodos de registro (gossip); `JWT_SECRET` para validar
  tokens.
- **Protocolo:** RPC; gossip push-pull de estado completo cada 1 s; fusión por última
  escritura (LWW).

Cómo decide: cada nodo acepta escrituras por su cuenta (no hay primario) y valida el token
localmente: firma, expiración y que el `agent_id` del token coincida con el de la operación.
Dos nodos que reciben versiones distintas de la misma entrada se quedan con la de marca de
tiempo mayor. `discover` filtra por lease vigente, versión y tags.

Por qué es distinto a los otros servicios: el estado del registro es reconstruible. Si se
pierde, los agentes vuelven a publicar en cuanto `renew_lease` les responde `NOT_FOUND`. Por
eso podemos permitir que sea eventualmente consistente y no necesita replicación sincrónica
ni disco.

Fallos: si cae un nodo, el cliente pasa al siguiente. Si caen dos, el tercero atiende todo.
Al volver, un nodo empieza vacío y se llena con la primera ronda de gossip (en la Fase 1 lo
medimos: 8 entradas resincronizadas en menos de 1 s, [EXP-2](experiments/EXP-2.md)).

### 3.6 Broker de mensajería (`broker/`)

- **Responsabilidad:** colas durables con entrega at-least-once: `cap.*`, `reply.*`, `dlq.*`.
- **Ubicación:** una réplica por nodo, puerto 7021.
- **Entradas y salidas:** `publish`, `consume`, `ack`, `nack`, `stats`, `list_messages`,
  `health`.
- **Estado:** tabla de mensajes en `broker-<n>.db` (message_id, cola, payload, estado
  PENDING/IN_FLIGHT/ACKED/DEAD, intentos, delivery_id, visible_at).
- **Dependencias:** nodo replicado.
- **Protocolo:** RPC; todas las operaciones que cambian el estado, incluido `consume`, son
  mutaciones replicadas.

Cómo decide: `consume` toma el mensaje PENDING más antiguo de la cola, lo pasa a IN_FLIGHT con
`visible_at = ahora + 30 s` y devuelve un `delivery_id`. `ack` lo marca ACKED. `nack`, o un
`visible_at` vencido, lo devuelve a PENDING con un intento más; al tercer intento fallido va a
`dlq.{capability}`. El reaper que busca mensajes vencidos corre cada 2 s, solo en el
primario, y cada vencimiento que encuentra es también una mutación replicada (`expire`).

Por qué `consume` se replica: si solo se replicaran `publish` y `ack`, tras una promoción el
nuevo primario creería PENDING un mensaje que ya estaba en manos de un consumidor, y lo
entregaría dos veces de inmediato. Replicando `consume` con su `visible_at`, el nuevo primario
respeta el plazo y solo lo reentrega si de verdad vence. Como `visible_at` es una marca de
tiempo absoluta, dependemos de que los relojes de los nodos coincidan; en nuestro despliegue
los tres contenedores comparten el reloj del host.

Fallos: si muere el primario, los mensajes en vuelo siguen en los standbys con su estado, y
el nuevo primario reanuda el reaper. Si muere un consumidor, su mensaje reaparece a los 30 s.

### 3.7 Orquestador (`orchestrator/`)

- **Responsabilidad:** ejecutar tareas de varios pasos, con reintentos e historial.
- **Ubicación:** una réplica por nodo, puerto 7031.
- **Entradas y salidas:** `create_task`, `get_task`, `list_tasks`, `cancel_task`, `health`.
  Hacia afuera usa el registro (`discover`) y el broker (publica en `cap.*`, consume de
  `reply.orchestrator`).
- **Estado:** tareas, pasos y eventos en `orchestrator-<n>.db`.
- **Dependencias:** nodo replicado, registro y broker.
- **Protocolo:** RPC. Sus escrituras pasan por un `TaskStore` replicado
  (`orchestrator/task_store.py`): después de cada escritura, la transición que se envía a los
  standbys son las filas completas de esa tarea (`put_task`), que el standby inserta o
  actualiza. Repetir una transición no duplica eventos.

Cómo decide: solo el primario ejecuta el bucle de tareas (cada 1 s). Por cada paso PENDING
comprueba con `discover` que hay al menos una instancia viva de la capacidad (si no, registra
`UNAVAILABLE` y no publica), lo marca RUNNING, publica la petición con
`idempotency_key = {task_id}:{step_id}` y espera la respuesta en `reply.orchestrator`. Con la
respuesta marca el paso DONE y pasa al siguiente. Hace hasta 3 intentos por paso (esperas de
1, 2 y 4 s), salvo ante `VALIDATION_ERROR`.

Fallos: cuando una réplica se promueve, antes de entrar al bucle ejecuta
`recover_pending_tasks` sobre su copia: los pasos que estaban RUNNING vuelven a ejecutarse con
la misma `idempotency_key` (evento `STEP_REASSIGNED`) y las tareas no terminales continúan.
Lo hace una vez por término. Si el broker o el registro no responden, el intento cuenta como
fallido y se reintenta según la política de pasos.

Por qué solo el primario ejecuta el bucle: si dos réplicas ejecutaran tareas a la vez,
publicarían dos veces cada paso y escribirían historiales distintos. Con un solo ejecutor y
su estado replicado, la réplica que lo sustituye sabe exactamente en qué paso iba. Repetir un
paso tras la promoción es seguro porque va con la misma `idempotency_key`.

### 3.8 Supervisor del nodo (`runtime/supervisor.py`)

- **Responsabilidad:** arrancar los procesos de su nodo, relanzarlos si mueren y ofrecer la
  API de administración.
- **Ubicación:** uno por nodo; es el proceso principal del contenedor. Puerto 7050.
- **Entradas y salidas:** `spawn_agent`, `kill_agent`, `kill_service`, `status`,
  `stop_node`.
- **Estado:** tabla en memoria de sus procesos hijos (pid, rol, política de reinicio).
- **Dependencias:** ninguna fuera de su nodo.
- **Protocolo:** `subprocess.Popen` para lanzar; `poll()` y `health` por RPC cada 1 s para
  vigilar; RPC para la API.

Cómo decide: los procesos de servicio se relanzan siempre; los agentes se relanzan si se
lanzaron con `restart=True` (los base sí; los de prueba no, para que las pruebas de fallo
controlen qué pasa).

Por qué uno por nodo y no uno global: un supervisor global sería un punto único de fallo y,
además, tendría que lanzar procesos en otros contenedores, lo que exige otro protocolo. Con
uno por nodo, cada supervisor solo toca su máquina.

Fallos: si el supervisor muere, Docker detiene el contenedor y mueren todos sus procesos.
Por diseño tratamos esa situación como la caída del nodo entero; no usamos la política de
reinicio de Docker, para que el relanzamiento de un nodo sea una acción explícita
(`make node-up N`). La promoción de réplicas no depende de ningún supervisor: la deciden los
standbys.

### 3.9 Agentes (`sdk/agent.py`, `agents/`, `agents/runner.py`)

- **Responsabilidad:** atender capacidades (echo.text, math.add/mul, workflow.echo_math y los
  agentes de prueba).
- **Ubicación:** procesos lanzados por el supervisor de cada nodo con
  `python -m agents.runner --type <tipo>`; una instancia de cada agente base por nodo.
- **Entradas y salidas:** consume de `cap.<capacidad>`; publica en la cola `reply_to` de cada
  petición.
- **Estado:** su identidad en `data/agents/<tipo>.json` (agent_id y token) y la caché de
  idempotencia en memoria (5 min).
- **Dependencias:** identidad, registro y broker, a través del SDK.
- **Protocolo:** RPC hacia los servicios. Cada 5 s hace heartbeat a identidad y renueva su
  lease en el registro.

Cómo decide: ante `renew_lease` con `NOT_FOUND`, vuelve a publicar; ante `heartbeat` con
`AUTH_ERROR`, se registra de nuevo. Si alcanza su `max_concurrency`, rechaza con `OVERLOADED`
sin ejecutar. Una segunda entrega con la misma clave se responde desde la caché o espera la
ejecución en curso.

Identidad por nodo: como los nodos no comparten disco, la instancia de echo de cada nodo
tiene su propio `agent_id`. Para el registro son tres agentes que ofrecen la misma
capacidad, y eso es justo lo que queremos: `discover` encuentra las instancias vivas de
cualquier nodo y cualquiera de ellas puede consumir de la cola.

Fallos: si un agente muere, su supervisor lo relanza y conserva el mismo `agent_id` (está en
disco). Mientras tanto, las instancias de los otros nodos siguen consumiendo de la misma
cola, y el mensaje que quedó en vuelo reaparece a los 30 s.

Por qué un proceso por agente y una instancia por nodo: un proceso propio aísla los fallos (un
agente que se cuelga no arrastra a otros) y permite matarlo en las pruebas de fallo. Tener una
instancia de cada agente base en cada nodo hace que ninguna capacidad desaparezca al perder
uno o dos nodos.

### 3.10 SDK de cliente (`sdk/platform_client.py`, `sdk/messaging.py` y clientes de servicio)

- **Responsabilidad:** ofrecer las operaciones del contrato sin exponer la topología.
- **Ubicación:** dentro de cada cliente externo y de cada agente.
- **Entradas y salidas:** las operaciones del contrato; hacia adentro, RPC a los servicios.
- **Estado:** conexiones abiertas; `MessageBus` guarda el `client_id` de su cola de
  respuestas.
- **Dependencias:** topología y los cuatro servicios.
- **Protocolo:** `FailoverRpcClient` por servicio, con las direcciones en el orden de la
  topología.

Cómo decide: `request` publica en `cap.<capacidad>` con `reply_to = reply.<client_id>` y
sondea esa cola cada 0.4 s. Si no hay respuesta en `timeout_s`, reintenta hasta 3 veces con
la misma `idempotency_key` (esperas de 0.1, 0.5 y 2 s); si al final no hay respuesta, lanza
`REQUEST_FAILED`. Un rechazo no reintentable se devuelve en el primer intento.

Fallos: ante la caída de una réplica, el `FailoverRpcClient` pasa a la siguiente sin que el
código del cliente lo note. Los errores de aplicación de los servicios llegan al cliente sin
transformar.

Por qué el failover vive en el cliente: la alternativa era un proxy o balanceador delante de
cada servicio, que sería un proceso más que puede caerse y que, si fuera una herramienta
externa, estaría haciendo el failover por nosotros (prohibido por la metodología). Con el
failover en el SDK no hay intermediarios y la decisión está en nuestro código.

## 4. Operación de punta a punta

Seguimos una petición a `workflow.echo_math`, la capacidad compuesta del proyecto: un cliente
externo pide procesar `{"text": "hola", "a": 2, "b": 3, "k": 4}` y espera `{"result": 20}`.
La tarea tiene tres pasos: `echo.text` con el texto, `math.add` con `a` y `b`, y `math.mul`
con el resultado de la suma y `k` (`orchestrator/workflows.py`). Partimos del estado de
arranque: los tres primarios están en `node1` y los standbys en `node2` y `node3`.

En cada paso indicamos el mensaje, la decisión que se toma y el estado que cambia. Cada vez
que escribimos "se replica" queremos decir que el primario aplica el cambio, lo envía a los
dos standbys por el mirror y espera sus dos `ACK` antes de responder (sección 3.3).

**1. El cliente publica la petición.** `PlatformClient.request` construye el sobre con
`message_id`, `correlation_id`, `idempotency_key` (K1) y `reply_to = reply.<client_id>`, y
llama `publish` por RPC. El `FailoverRpcClient` prueba primero `broker-1`, que es el primario
y acepta.
*Estado:* fila nueva PENDING en la cola `cap.workflow.echo_math`; se replica. Solo entonces el
cliente recibe el `message_id`: a partir de aquí la petición existe en las tres réplicas.

**2. Un agente workflow la consume.** Las tres instancias de workflow (una por nodo) llaman
`consume` cada 0.4 s. Supongamos que la obtiene la de `node3`. `broker-1` decide darle el
mensaje PENDING más antiguo de la cola.
*Estado:* el mensaje pasa a IN_FLIGHT con un `delivery_id` y `visible_at = ahora + 30 s`; se
replica. Si este agente muere sin hacer ack, el mensaje vuelve a estar disponible a los 30 s
en cualquier réplica que sea primaria entonces.

**3. El agente crea la tarea.** Su caché de idempotencia no tiene K1, así que ejecuta el
handler: llama `create_task(workflow="workflow.echo_math", input)` al orquestador. Atiende
`orchestrator-1`, que resuelve la plantilla en tres pasos.
*Estado:* tarea PENDING, tres pasos PENDING y evento `TASK_CREATED`; se replica como
`put_task` con las filas completas. El agente recibe el `task_id` y empieza a consultar
`get_task` cada 0.5 s.

**4. El orquestador ejecuta el primer paso.** En su siguiente vuelta (como mucho 1 s) el bucle
de `orchestrator-1` encuentra el paso `echo_step` PENDING. Primero llama `discover("echo.text")`
a un nodo de registro: hay instancias vivas, así que sigue (si no hubiera, registraría
`UNAVAILABLE` sin publicar nada). Marca el paso RUNNING, intento 1, y publica la petición en
`cap.echo.text` con `idempotency_key = <task_id>:<step_id>` y respuesta a `reply.orchestrator`.
*Estado:* tarea RUNNING, paso RUNNING y evento `STEP_STARTED` en el orquestador (se replica);
mensaje PENDING en `cap.echo.text` en el broker (se replica).

**5. Un agente echo lo atiende.** Cualquier instancia de echo lo consume (IN_FLIGHT, se
replica), ejecuta, publica `{"text": "hola"}` en `reply.orchestrator` (se replica) y hace
`ack` del mensaje original (ACKED, se replica).

**6. El orquestador recibe la respuesta.** Consume de `reply.orchestrator`, comprueba que el
`correlation_id` corresponde a la petición que espera (una respuesta que no espera se
descarta con el evento `STALE_REPLY`) y hace ack.
*Estado:* paso DONE con su salida y evento `STEP_DONE`; se replica.

**7. Pasos dos y tres.** Se repiten los puntos 4 a 6. `add_step` recibe `a=2, b=3` y devuelve
`{"result": 5}`. `mul_step` resuelve `$steps.1.result = 5` y `$input.k = 4` y devuelve
`{"result": 20}`.
*Estado:* tras el último paso, tarea COMPLETED con `output = {"result": 20}` y evento
`TASK_COMPLETED`; se replica.

**8. El agente workflow responde.** Su siguiente `get_task` ve la tarea COMPLETED. El
`MessageBus` publica la respuesta en `reply.<client_id>` (se replica), guarda el resultado en
la caché de idempotencia bajo K1 y hace `ack` de la petición original (ACKED, se replica).

**9. El cliente recibe el resultado.** El cliente consulta `reply.<client_id>` cada 0.4 s;
consume la respuesta, comprueba que su `correlation_id` es el de su petición, hace `ack` y
`request` devuelve `{"result": 20}`.

En total, la operación produce unas 30 escrituras replicadas repartidas entre el broker y el
orquestador, y tarda alrededor de 3-4 s, casi todo en las esperas del bucle del orquestador
(1 s por vuelta) y de los sondeos. Identity no interviene en la ruta de la petición: solo
cuando un agente arranca o renueva su token. El registro interviene una vez por paso
(`discover`).

## 5. Dos fallos y recuperación

### 5.1 Por qué cualquier par de fallos está cubierto

Los componentes que pueden fallar son los procesos de cada nodo (réplica de identity, nodo
de registro, réplica del broker, réplica del orquestador, supervisor y agentes) y los nodos
enteros. Un fallo de nodo equivale a que fallen a la vez todos sus procesos.

El argumento de partida es de conteo. Cada nodo aloja exactamente una réplica de cada
servicio y una instancia de cada agente base, y cada proceso es una sola réplica o instancia.
Por tanto, un fallo (de proceso o de nodo) quita como mucho una réplica de cada servicio, y
dos fallos quitan como mucho dos. Como cada servicio tiene tres, **siempre queda al menos una
réplica de cada servicio y una instancia de cada agente base**. Lo que hay que justificar
entonces es que un servicio sigue funcionando con una sola réplica viva y que recupera sus
réplicas cuando vuelven. Agrupamos los pares según cómo reacciona el sistema:

**Grupo A. Dos réplicas del mismo servicio replicado (identity, broker u orquestador).**
Incluye dos procesos, un proceso y un nodo, o dos nodos, vistos desde ese servicio.
- *Caen los dos standbys:* el primario no recibe sus `ACK`, los desconecta y sigue solo en
  `REPLICATION_SOLO`. El cliente no nota nada; la durabilidad queda en el disco del primario
  hasta que vuelva un standby (garantía 8).
- *Cae el primario y un standby:* el standby que queda deja de recibir heartbeats, a los 3 s
  consulta al otro standby, no obtiene respuesta y se promueve solo (término + 1), en modo
  `REPLICATION_SOLO`. Durante esos 3-4 s las escrituras de ese servicio reciben `UNAVAILABLE`
  y el SDK las reintenta (ventana de 8 s); las lecturas de identity siguen.

**Grupo B. Réplicas de dos servicios distintos.** Cada servicio pierde una réplica y reacciona
por su cuenta como en el grupo A, pero con un standby todavía vivo. El peor caso es que caigan
los dos primarios: las dos promociones ocurren en paralelo porque no dependen una de otra. Si
uno de los servicios es el orquestador, el nuevo primario ejecuta `recover_pending_tasks` y
reasigna los pasos que estaban RUNNING con la misma `idempotency_key` (`STEP_REASSIGNED`).

**Grupo C. Nodos de registro.** Con dos nodos caídos, el tercero atiende `publish`, `renew` y
`discover`: los clientes llegan a él por failover. Las entradas de los agentes que murieron
con esos nodos caducan a los 15 s. Cuando un nodo vuelve, arranca vacío y se llena con la
primera ronda de gossip. Como el registro no guarda estado que no se pueda reconstruir, no
hace falta promoción.

**Grupo D. Agentes.** Cada capacidad base tiene una instancia por nodo, así que con dos
instancias caídas sigue habiendo una consumiendo de la misma cola. Si el nodo del agente caído
sigue vivo, su supervisor lo relanza con el mismo `agent_id`. El mensaje que el agente tenía en
vuelo reaparece a los 30 s; si era un paso de una tarea, el orquestador ya habrá vencido su
espera de 10 s y reintentado el paso con la misma clave. Los agentes de prueba (reject, slow,
failover) tienen una sola instancia a propósito, porque sirven para provocar fallos: no los
contamos como capacidades que la plataforma deba mantener.

**Grupo E. Supervisor.** No está en el camino de ninguna petición ni interviene en la
promoción. Si muere, el contenedor se detiene y el caso es el de un nodo caído (grupo F).

**Grupo F. Dos nodos enteros, o un nodo y un proceso de otro.** Es la combinación de los
grupos anteriores: en el nodo superviviente cada servicio tiene su réplica, que sigue como
primaria o se promueve, y siempre en `REPLICATION_SOLO`; su nodo de registro atiende todo, y
sus agentes base siguen consumiendo. Con un nodo y un proceso de otro nodo, el conteo es el
mismo: ningún servicio pierde más de dos réplicas.

El cliente externo no es un componente de la plataforma: si muere, no hay nadie a quien
mantener la funcionalidad.

### 5.2 Un par representativo: caen `node1` y `node2` durante la petición

Elegimos el caso más exigente: los dos nodos que caen incluyen todos los primarios
(`node1`), y el fallo ocurre en mitad de la tarea. Retomamos la petición de la sección 4 en el
punto 7: el paso `add_step` está RUNNING en `orchestrator-1` y su mensaje está IN_FLIGHT en
una instancia de math de `node1`. El agente workflow que atiende al cliente es el de `node3`.

- **t = 0.** `docker kill node1 node2`. Mueren sus procesos: las dos réplicas de cada servicio,
  dos nodos de registro, sus agentes y sus supervisores. En `node3` siguen vivos
  `identity-3`, `registry-3`, `broker-3`, `orchestrator-3` y sus agentes. Todos tienen el
  estado hasta la última escritura confirmada, por la replicación sincrónica.
- **t = 0-3 s.** El cliente y el agente workflow siguen sondeando. Sus llamadas a `broker-1`
  y `orchestrator-1` fallan por conexión rechazada; el `FailoverRpcClient` prueba `node2`
  (rechazada) y después `node3`, que todavía es standby y responde `UNAVAILABLE`. Los SDK
  reintentan dentro de su ventana de failover.
- **t ≈ 3 s.** `broker-3` y `orchestrator-3` llevan 3 s sin heartbeat. Cada uno consulta
  `STATUS` a su par de `node2`, no obtiene respuesta y se promueve solo: término 2,
  `REPLICATION_SOLO`. Lo mismo hace `identity-3`, aunque esta petición no lo necesita.
- **t ≈ 3-4 s.** `orchestrator-3`, ya primario, ejecuta `recover_pending_tasks` sobre su copia:
  `add_step` estaba RUNNING, así que vuelve a PENDING con el evento `STEP_REASSIGNED`. En su
  primera vuelta, `discover("math.add")` va a `registry-3`, que aún lista instancias de
  `node1` y `node2` (sus leases vencen a los 15 s), pero eso no importa: el orquestador no
  envía a una instancia concreta, sino a la cola `cap.math.add`. La publica en `broker-3` con
  la misma `idempotency_key`.
- **t ≈ 4-6 s.** La instancia de math de `node3` consume y responde. El mensaje del intento
  anterior sigue IN_FLIGHT en `broker-3` con su `visible_at`. A los 30 s reaparecerá y lo tomará
  math de `node3`, que ya tiene esa `idempotency_key` en su caché y responde sin volver a
  ejecutar. Esa respuesta llega al orquestador como `STALE_REPLY` y la descarta.
- **t ≈ 6-8 s.** `mul_step` se ejecuta normalmente en `node3`. La tarea queda COMPLETED.
- **t ≈ 8-9 s.** El agente workflow de `node3` ve la tarea terminada en `orchestrator-3`,
  publica la respuesta en `broker-3` y el cliente la consume.

**Qué observa el cliente.** La petición tarda unos 9 s en lugar de 3-4 y devuelve
`{"result": 20}`, sin ningún error. Si la espera supera su `timeout_s` (10 s por defecto), el
cliente reintenta con la misma K1. La instancia de workflow de `node3` tiene K1 en curso en su
caché y hace que la segunda entrega espere el mismo resultado, así que no se crea otra tarea.
El cliente recibe una sola respuesta correcta.

**La variante desfavorable.** Si el agente workflow que atendía la petición hubiera estado en
`node1`, la petición original reaparecería a los 30 s en `broker-3` y la tomaría el workflow
de `node3`. Para entonces el cliente ya habría reintentado con K1, y ese workflow, sin la
caché del proceso muerto, crearía una segunda tarea. El cliente recibe igualmente un
resultado correcto, pero queda una tarea huérfana que se completa sin que nadie la espere.
Es una consecuencia de dos no-garantías ya declaradas en el contrato: `create_task` no es
idempotente y la caché de idempotencia no sobrevive al proceso.

**Recuperación.** Con `make node-up 1` y `make node-up 2` vuelven los contenedores. Sus
réplicas se conectan al mirror, envían `JOIN` con término 1, reciben del primario de término 2
un `WELCOME` con el snapshot completo y quedan como standbys; el primario sale de
`REPLICATION_SOLO`. Sus nodos de registro se llenan por gossip y sus agentes arrancan con el
mismo `agent_id` que tenían en disco. Los primarios se quedan en `node3`: no hay vuelta
automática al nodo original, porque no aporta nada y provocaría otra promoción.

### 5.3 Cómo lo verificamos

Cada grupo tendrá una prueba E2E en `tests/e2e/test_two_failures.py`, contra los tres
contenedores, con este esquema: lanzar la petición (o una tarea larga con `slow`), provocar
los dos fallos con `docker kill` o con la API `kill_service` del supervisor mientras está en
curso, y comprobar:

| Grupo | Fallos provocados | Qué se comprueba |
|---|---|---|
| A | primario + standby del broker | la petición termina con el resultado correcto; `health` de la réplica restante: primaria, término 2, `REPLICATION_SOLO` |
| B | primario del broker + primario del orquestador | la tarea termina; su historial tiene `STEP_REASSIGNED` con la misma `idempotency_key` |
| C | dos nodos de registro | `discover` responde y un agente nuevo publica y es descubierto |
| D | dos instancias de math | la tarea termina con la instancia restante; el supervisor relanza las caídas con el mismo `agent_id` |
| F | `node1` + `node2` (el trazado de 5.2) | resultado correcto, a lo sumo una respuesta por K1 en el cliente, tarea COMPLETED |
| Recuperación | después de F, `node-up` de los dos nodos | las réplicas vuelven como standbys y su estado es idéntico al del primario (comparamos un hash del snapshot de cada una) |

Las pruebas no usan esperas largas fijas: esperan con un plazo máximo a que se cumpla cada
condición (rol, término, estado de la tarea). Además de la aserción, cada ejecución guarda la
evidencia en `docs/evidence/` como JSONL (los logs de eventos de los procesos con rol, término
y `correlation_id`), igual que los experimentos de la Fase 1, para que la campaña de fallos de
la Fase 3 pueda reconstruir el orden de los hechos.

## Estado de implementación

Al 1 de enero de 2027 el repositorio tiene:

- Transporte TCP/NDJSON con failover entre réplicas y topología estática
  (`common/transport.py`, `common/topology.py`).
- Replicación primario-backup con promoción, fencing por término, `JOIN` y snapshot
  (`common/replication.py`), por ahora con **un** standby por servicio.
- Servidores nativos de identity, registro (gossip sobre TCP), broker y orquestador (con su
  almacén de tareas replicado y la recuperación de pasos al promover), con sus pruebas
  unitarias.
- Clientes TCP nativos de los cuatro servicios, conviviendo todavía con la ruta antigua
  sobre Ray.

Falta, y es el trabajo hasta la defensa:

- Pasar de uno a dos standbys, con la regla de elección de la sección 3.3, el modo
  `REPLICATION_SOLO` y el evento `REPLICATION_DIVERGED`.
- Ajustar `FailoverRpcClient` para que un timeout no se reintente en otra réplica (hoy sí lo
  hace) y añadir la ventana de failover de 8 s descrita en 3.1.
- Supervisor por nodo, `agents/runner.py` y despliegue en tres contenedores.
- Eliminar Ray (`common/ray_support.py`, `runtime/bootstrap.py`, `sdk/agent.py` y la ruta
  antigua de los clientes) y migrar las pruebas E2E, incluidas las de la sección 5.3.

### Evidencia en el repositorio

Lo implementado hasta ahora está cubierto por pruebas unitarias deterministas que se pueden
ejecutar con `python -m pytest tests/unit`:

| Mecanismo del informe | Sección | Pruebas |
|---|---|---|
| Transporte RPC, timeouts, failover entre réplicas | 3.1 | `tests/unit/test_transport.py` (16) |
| Replicación sincrónica, promoción, fencing por término, `JOIN` y snapshot | 3.3 | `tests/unit/test_replication.py` (23) |
| Identidad replicada | 3.4 | `tests/unit/test_identity_native.py` (7) |
| Registro sobre TCP y gossip LWW | 3.5 | `tests/unit/test_registry_native.py` (5), `tests/unit/test_registry_gossip.py` (9) |
| Colas replicadas del broker (consume, ack, reentrega, DLQ) | 3.6 | `tests/unit/test_broker_native.py` (10) |
| Almacén de tareas replicado y reasignación al promover | 3.7 | `tests/unit/test_orchestrator_store_replication.py` (4), `tests/unit/test_orchestrator_native.py` (14) |

El comportamiento de dominio que se conserva de la Fase 1 tiene además sus experimentos con
evidencia en `docs/evidence/`: la resincronización del registro tras caer un nodo
([EXP-2](experiments/EXP-2.md)), la reentrega de un mensaje cuando muere el agente que lo
procesaba ([EXP-3](experiments/EXP-3.md), garantías 3 y 4) y el rechazo por sobrecarga con
reintentos acotados ([EXP-4](experiments/EXP-4.md), garantía 6).

## Referencias de terceros

Ray, Raft y los sistemas de bases de datos citados se mencionan solo como comparación
técnica y educativa. Sus nombres y marcas pertenecen a sus respectivos dueños; este proyecto
se desarrolla de forma independiente y no está afiliado a ellos, ni patrocinado o respaldado
por ellos, ni es una implementación oficial de ninguno.
