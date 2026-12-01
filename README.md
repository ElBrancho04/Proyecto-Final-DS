# Plataforma Distribuida de Agentes y Capacidades

Proyecto final de Sistemas Distribuidos (MatCom, Universidad de La Habana) — tema P06: una
capa de middleware distribuida que da a los agentes identidad persistente, registro y
descubrimiento por capacidades, mensajería con rechazos explícitos, gestión del ciclo de vida
de tareas y tolerancia a fallos, ejercitada con agentes deterministas locales.

Esta entrega corresponde a la **Fase 1**: prototipo distribuido sobre Ray. El contrato externo
que sobrevivirá al rediseño nativo sin Ray está congelado en
[docs/contract.md](docs/contract.md).

**Autores:**
- Darío Francisco Alfonso Urrutia — [@D4R102004](https://github.com/D4R102004) — grupo C-412
- Abraham Rey Sánchez Amador — [@ElBrancho04](https://github.com/ElBrancho04) — grupo C-411

## Requisitos

- Linux o WSL, con `make` y Python 3.12+
- Dependencias: `pip install -r requirements.txt`
- Configuración: copiar `.env.example` a `.env` (definir un `JWT_SECRET` de al menos 32 bytes)

## Uso

| Comando | Acción |
|---|---|
| `make up` | Levanta el clúster Ray y la plataforma: 6 servicios (identity, registry1-3, broker, orchestrator) + 5 agentes base (echo, math, slow, failover, workflow) |
| `make test` | Suite completa: 155 pruebas unitarias (sin Ray) + 17 E2E contra el stack real |
| `make smoke` | 4 verificaciones de integración rápida |
| `make demo` | Recorre los 9 escenarios del proyecto en orden |
| `make chaos` | Experimentos de caos EXP-2..4 con evidencia estructurada |
| `make down` | Detiene la plataforma y el clúster |

Experimento EXP-1 (sonda de comportamiento de Ray):
`PYTHONPATH=. python3 scripts/ray_probe.py`

Cada demo/experimento escribe su evidencia en `docs/evidence/` como JSONL; los logs de
consola se capturan complementariamente con `2>&1 | tee <archivo>`.

## Estructura del repositorio

```
plataforma/
├── common/          contrato compartido: mensajes, errores, modelos, frontera con Ray
├── identity/        servicio de identidad (JWT HS256, SQLite)
├── registry/        registro de capacidades: estado + nodo + gossip + cliente con failover
├── broker/          colas at-least-once sobre SQLite (visibility timeout, DLQ)
├── orchestrator/    tareas, pasos, historial append-only, ejecución por broker
├── sdk/             BaseAgent, MessageBus, PlatformClient (fachada del contrato)
├── agents/          agentes deterministas: echo, math, reject, slow, failover, workflow
├── runtime/         bootstrap del stack y lanzamiento de agentes
├── scripts/         smoke, demo, chaos, ray_probe
├── tests/           unit/ (sin Ray) y e2e/ (stack real)
└── docs/            arquitectura, contrato, mapa de dependencias, experimentos, evidencia
```

## Documentación

- [docs/architecture.md](docs/architecture.md) — servicio y garantías, diagrama de
  componentes (lógicos y de Ray), recorrido end-to-end, modelo de confianza y límites
  conocidos.
- [docs/contract.md](docs/contract.md) — contrato de comportamiento congelado: operaciones,
  formato de mensajes, códigos de rechazo, estados y garantías.
- [docs/ray-dependency-map.md](docs/ray-dependency-map.md) — qué aporta Ray y qué es código
  propio, con la evidencia observada y las preguntas para el rediseño nativo.
- [docs/experiments/](docs/experiments/) y [docs/evidence/](docs/evidence/) — cuatro
  experimentos formales con predicción pre-registrada y evidencia estructurada.

## Límites conocidos

Declarados con su efecto observable en
[architecture.md §5](docs/architecture.md#5-límites-conocidos-con-su-efecto-observable):
actores únicos de identity/broker/orchestrator, registro en memoria con auto-reconstrucción,
caché de idempotencia por proceso, descubrimiento eventualmente consistente, tokens vigentes
en el registro tras desactivar, sin nonce contra replay, entre otros. La seguridad y el
modelo de confianza están en [architecture.md §4](docs/architecture.md#4-modelo-de-confianza).