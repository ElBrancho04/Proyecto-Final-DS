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
- **Evidencia recopilada:** `docs/evidence/exp4_overload_retries_<marca_de_tiempo>.jsonl`
  (contadores de mensajes por idempotency_key, códigos de rechazo, duraciones, calibración).
- **Resultado observado:** PENDIENTE.
- **Conclusión:** PENDIENTE.
- **Incertidumbre restante:** la mezcla exacta de respuestas y rechazos de la fase C es una
  carrera y no se predice punto a punto; el experimento no mide latencias percentiles ni
  sostenibilidad bajo carga prolongada (F16 sostenido). (Se completa tras la ejecución si surge
  algo adicional.)