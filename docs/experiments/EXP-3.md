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
- **Evidencia recopilada:** `docs/evidence/exp3_agent_failure_<marca_de_tiempo>.jsonl` — incluye
  el estado persistido del orquestador (persisted_task: steps, attempts y task_events completos).
- **Resultado observado:** PENDIENTE.
- **Conclusión:** PENDIENTE.
- **Incertidumbre restante:** demuestra la reentrega y la idempotencia ante un consumidor muerto
  y una reentrega; no mide reentregas múltiples encadenadas ni el efecto con varios consumidores
  competidores de la misma cola. Si la anomalía del listado se reproduce, su causa queda sin
  explicar por este experimento. (Se completa tras la ejecución si surge algo adicional.)