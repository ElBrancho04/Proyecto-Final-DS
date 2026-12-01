# EXP-4 — Sobrecarga y reintentos

- **Escenario:** F16 · sobrecarga + F17 · amplificación de reintentos.
- **Carga de trabajo:** fase A: un request con reintentos por defecto del bus contra un servidor
  que rechaza siempre; fase B: una tarea contra el mismo servidor (reintento exclusivo del
  orquestador); fase C: seis requests concurrentes de 2 s contra un agente slow con
  max_concurrency=2 y un solo nivel de reintento del llamador.
- **Afirmación bajo prueba:** la sobrecarga produce rechazos explícitos OVERLOADED retryable con
  correlation_id; el bus reintenta con la misma idempotency_key (amplificación acotada 1+3) y,
  agotados los reintentos, devuelve el último reject sin lanzar; el orquestador es la única capa
  de reintento de sus pasos (3 mensajes exactos, nunca 4) y falla explícitamente; el reintento del
  llamador añade a lo sumo una amplificación adicional acotada.
- **Predicción:**
  - fase A: respuesta reject OVERLOADED retryable con correlation_id; exactamente 4 mensajes en
    cap.math.add con UNA idempotency_key;
  - fase B: tarea FAILED con attempt=3, 3 mensajes con la key del paso, 2 STEP_RETRY, duración
    10-18 s (variabilidad del tick del orquestador frente a las esperas de reintento);
  - fase C: calibración del primer serve tras el spawn < 3 s (piloto: 1.56 s); 10 mensajes
    totales (6 originales + 4 reintentos) y 6 idempotency_keys distintas; respuestas entre 2 y 5
    con el complemento en rejects OVERLOADED (la mezcla exacta depende de la carrera entre el
    drenaje del agente y los reintentos: se predice el espacio de desenlaces, no el punto);
    request_failed = 0 esperado.
- **Configuración:** RejectAgent bajo demanda (math.add → OVERLOADED retryable incondicional);
  SlowAgent con max_concurrency=2; bus del llamador con max_retries=3 por defecto en fase A y 1
  en fase C; orquestador con MAX_STEP_ATTEMPTS=3 y bus max_retries=0 en fase B; timeout del
  llamador 12 s en fase C; recopilación de resultados con excepciones (asyncio.gather con
  return_exceptions=True) para observar todos los desenlaces. Calibración: la fase C mide el
  primer serve tras el spawn (el arranque del serving no es instantáneo — fenómeno observado en
  el piloto).
- **Disparador del fallo:** fases A/B: sustitución de MathAgent por RejectAgent (kill del base +
  spawn bajo demanda); fase C: saturación por concurrencia (6 > 2, sin fallo externo inyectado).
- **Evidencia recopilada:** `docs/evidence/exp4_overload_retries_20261201_040510.jsonl`
  (contadores de mensajes por idempotency_key, códigos de rechazo, duraciones, calibración).
- **Resultado observado:** fase A: reject OVERLOADED retryable con correlation_id; exactamente
  4 mensajes en cap.math.add con una sola idempotency_key (traza completa: 4 BUS_REQUEST_SENT,
  3 BUS_REQUEST_RETRY con esperas de 0.1/0.5/2.0 s, BUS_REQUEST_REJECT_EXHAUSTED con attempts=4,
  último reject devuelto sin lanzar). fase B: tarea FAILED con attempt=3, exactamente 3 mensajes
  con la key del paso, 2 STEP_RETRY, duración 11125.6 ms (dentro del rango previsto; la
  variabilidad entre corridas confirma la dependencia del tick del orquestador frente a las
  esperas de reintento). fase C: calibración del primer serve tras el spawn 1562.9 ms (< 3 s);
  10 mensajes totales y 6 idempotency_keys distintas, exactamente como se predijo; 4 respuestas
  y 2 rejects OVERLOADED (dentro del espacio previsto de 2 a 5 respuestas: la carrera entre el
  drenaje del agente y los reintentos curó más solicitudes que en el piloto); request_failed=0.
- **Conclusión:** la predicción se cumplió. La sobrecarga produce rechazos explícitos con código,
  marca de reintento y correlation_id; la amplificación queda acotada exactamente como fue
  diseñada — el bus amplifica 1+3 con la misma idempotency_key y devuelve el último reject sin
  lanzar; el orquestador genera exactamente 3 mensajes (nunca 4) porque es la única capa de
  reintento de sus pasos, y falla explícitamente; el reintento del llamador añade una capa
  adicional acotada. El espacio de desenlaces de la fase C quedó validado (la mezcla exacta es
  una carrera entre drenaje y reintentos, como se predijo).
- **Incertidumbre restante:** la mezcla exacta de la fase C sigue siendo una carrera y no se
  predice punto a punto; no se midieron latencias percentiles ni sostenibilidad bajo carga
  prolongada (F16 sostenido). El efecto de la calibración (el primer serve tras el spawn tardó
  ~1.5 s) sobre clientes que llegan antes de que el serving arranque quedó observado pero no
  sistematizado.