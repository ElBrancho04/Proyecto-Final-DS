# EXP-3 — Caída de un agente a mitad del handler y reentrega

- **Escenario:** F1 · fallo de un único proceso (del consumidor con mensaje en vuelo) + F9 ·
  entrega duplicada de solicitudes.
- **Carga de trabajo:** tarea de un paso (io.sleep 6 s) contra un agente slow dedicado; dos
  corridas: (a) el reemplazo permanece vivo hasta la reentrega (absorción por la caché de
  idempotencia); (b) el reemplazo se mata tras completar la tarea y un tercer consumidor con
  caché fría atiende la reentrega (re-ejecución real).
- **Afirmación bajo prueba:** un crash del consumidor a mitad del handler no pierde ni duplica
  efectos observables: el mensaje sobrevive y se reentrega (at-least-once), el orquestador
  reintenta el paso con la misma idempotency_key como única capa de reintento, la reentrega ante
  caché viva se absorbe sin re-ejecución, ante caché fría se re-ejecuta (límite conocido de la
  caché por proceso), y el flujo completa.
- **Predicción:**
  - kill verificado con el mensaje en estado IN_FLIGHT (a ~2-4 s de crear la tarea);
  - STEP_RETRY a ~11-13 s (timeout del executor 10 s + tick del orquestador);
  - tarea COMPLETED con attempt=2 en ambas corridas, con la idempotency_key del paso estable
    ({task_id}:{step_id});
  - el mensaje original pasa IN_FLIGHT → reentregado → ACKED tras ~30 s de su consumo original;
  - redelivery_ms (terminal→ACKED; incluye la espera del visibility timeout): corrida A ≈ 10-14 s,
    corrida B ≈ 16-20 s; delta B−A ≈ 6 s ± 1.5 s (duración del handler re-ejecutado);
  - respuestas de la tarea en reply.orchestrator: 2 por diseño en ambas corridas (la respuesta
    del intento completado ACKED y la respuesta huérfana de la reentrega PENDING). Nota: el
    piloto observó 1 en la corrida A (la respuesta ACKED del intento no apareció en el listado
    filtrado); la corrida formal incluye diagnóstico sin filtro para decidir si fue un artefacto
    de medición o comportamiento real.
- **Configuración:** LEASE_S=15, visibility_timeout=30 s, max_attempts=3, reaper cada 2 s,
  timeout del executor 10 s, MAX_STEP_ATTEMPTS=3 con esperas de reintento de (1, 2, 4) s, tarea
  de un paso io.sleep 6 s, tres instancias slow (primaria / reemplazo / caché fría), kill abrupto
  con ray.kill(no_restart=True). Nota de calibración: tras el piloto, redelivery_ms se definió
  como terminal→ACKED; la ventana en PENDING dura menos de un ciclo del consumidor y no es
  observable de forma fiable.
- **Disparador del fallo:** kill del agente primario verificado con el mensaje IN_FLIGHT (sondeo
  del broker); corrida B: kill adicional del reemplazo inmediatamente después de completar la
  tarea, antes de la reentrega.
- **Evidencia recopilada:** `docs/evidence/exp3_agent_failure_20261201_040354.jsonl` — incluye
  el estado persistido del orquestador (persisted_task: steps, attempts y task_events completos).
- **Resultado observado:** ambas corridas COMPLETED con attempt=2 y la idempotency_key del paso
  estable ({task_id}:{step_id}). Kill verificado con el mensaje en IN_FLIGHT (a 2244 ms y
  2679 ms de crear la tarea). STEP_RETRY a 11931 ms y 12195 ms (dentro de lo previsto). El
  estado persistido del orquestador (persisted_task) muestra la secuencia completa y ordenada
  TASK_CREATED → STEP_STARTED → STEP_RETRY (con el error del intento 1 persistido en el paso) →
  STEP_REASSIGNED → STEP_DONE (candidate_agent_id del reemplazo) → TASK_COMPLETED, y el mismo
  idempotency_key en todos los eventos del paso. Reentrega: corrida A redelivery_ms=10537
  (outcome absorbed, BUS_IDEMPOTENCY_HIT con la clave del paso); corrida B redelivery_ms=17672
  (outcome reexecuted por el consumidor con caché fría); delta B−A = 7135 ms, dentro del margen
  previsto (6 s ± 1.5 s) y consistente con la duración del handler re-ejecutado (6 s de sleep
  más ciclos de sondeo).
  La anomalía del listado de respuestas se reprodujo (corrida A: 1 fila; corrida B: 2) y el
  diagnóstico sin filtro permitió explicarla: la republicación de una respuesta servida desde la
  caché de idempotencia reutiliza el message_id de la respuesta original (la copia solo cambia
  el correlation_id), y el broker almacena con INSERT OR REPLACE por message_id — ambas
  publicaciones colapsan en una sola fila, sobrescribiendo incluso su estado (ACKED → PENDING).
  En la corrida A el reemplazo sobrevivió a la reentrega y su cache-hit aplastó la fila de la
  respuesta del intento 2; en la corrida B el reemplazo murió antes de la reentrega, no hubo
  cache-hit y las dos filas existen como se diseñó.
- **Conclusión:** las afirmaciones se cumplieron: la entrega es at-least-once (el mensaje
  sobrevivió al crash y se reentregó tras el visibility timeout), el orquestador es la única
  capa de reintento con clave estable, la reentrega ante caché viva se absorbe sin re-ejecución
  y ante caché fría se re-ejecuta (límite conocido de la caché por proceso, con el costo
  medido: ~7 s adicionales), y el flujo completa tras el reemplazo. Se descubrió y explicó un
  efecto colateral no previsto: la republicación de respuestas cacheadas colapsa filas en el
  store del broker por reutilizar el message_id. Es benigno para la entrega (las respuestas se
  corresponden por correlation_id y los duplicados son tolerados por at-least-once), pero
  degrada la auditabilidad del log de respuestas y, en una ventana de timing estrecha, podría
  sobrescribir una respuesta aún no consumida de otra correlación (costaría un intento del
  orquestador).
- **Incertidumbre restante:** no se midieron reentregas múltiples encadenadas ni el efecto con
  varios consumidores competidores de la misma cola. El mecanismo de colapso por message_id
  quedó caracterizado y explicado, pero su ventana de carrera (sobrescritura de una respuesta
  pendiente de otra correlación) no se provocó deliberadamente; la corrección propuesta (message_id
  nuevo en la republicación de respuestas cacheadas) se deja para el rediseño nativo de la Fase 2.