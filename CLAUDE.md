# CLAUDE.md

Kafka Agent Mesh: an event-driven multi-agent system that investigates suspicious
card transactions. LangGraph agents communicate **only through Kafka topics**.
It's a portfolio project, so code must be simple, readable and easy to explain.
Don't over-engineer.

## Architecture

```
producer ──> [transactions] ──> detector (rules, no LLM) ──> [alerts]
                  │                                              │
                  └──> investigator's history view               v
                                       investigator (LangGraph + tools) ──> [investigations]
                                                                                 │
                                                                                 v
                                          policy agent (LangGraph + RAG over policies/) ──> [decisions]

any service ── unrecoverable failure ──> [dlq]
api (FastAPI) builds a read model from alerts/decisions/dlq; dashboard (Streamlit) reads the api only
```

| Topic | Key | Partitions | Retention | Producer | Consumers |
|---|---|---|---|---|---|
| transactions | customer_id | 3 | 1d | producer | detector, investigator (history) |
| alerts | customer_id | 3 | 7d | detector | investigator, api |
| investigations | customer_id | 3 | 7d | investigator | policy |
| decisions | customer_id | 3 | 7d | policy | api, eval |
| dlq | original key | 1 | 14d | any | api |

Kafka runs in Docker (single broker, KRaft, `apache/kafka:4.3.2`). All Python
services run on the host.
- From the host: `localhost:9092`
- Inside the Docker network: `kafka:29092`

## Rules that must not be broken

1. **Services talk only through Kafka.** No database shared between services.
   Local stores (the investigator's history, the API's read model) are views
   rebuilt by consuming topics.
2. **Key every message by `customer_id`.** This gives per-customer ordering and
   keeps the detector's per-customer window correct when it is scaled out.
3. **Never call the LLM per transaction.** Only alerts reach the LLM agents.
4. **Every message is a Pydantic model in `src/agent_mesh/schemas.py`.** Parse
   with `Model.model_validate_json(...)`, never pass raw dicts around. Models
   ignore unknown fields (tolerant reader). Add new fields as optional, and bump
   `schema_version` for breaking changes.
5. **Each event embeds its parent** (alert → investigation → decision), so
   consumers never need a lookup.
6. **Alert IDs are deterministic** (`uuid5` of the triggering transaction ID),
   so a replayed transaction produces the same alert and dedup can catch it.
7. **Fraud labels never go on the wire.** The eval script owns ground truth.
8. **LLM provider comes from `.env`** (`LLM_PROVIDER`, default `ollama`).
   Everything must work on free providers. Unit tests use fake LLMs and never
   touch the network.
9. **Topics are created only by `scripts/create-topics.sh`** (broker
   auto-create is off). A new topic means updating that script and `topics.py`.

## Layout (planned; filled in stage by stage)

```
docker-compose.yml, Makefile, scripts/create-topics.sh   infra
src/agent_mesh/
  config.py      pydantic-settings, the only place that reads .env
  schemas.py     all message models
  topics.py      topic name constants
  kafka.py       producer/consumer helpers + shared run_worker() loop
  llm.py         get_chat_model() provider factory
  log.py, reliability.py   structured logging, retry, DLQ, idempotency
  producer/ detector/ investigator/ policy/ api/ dashboard/
policies/        markdown policy docs (POL-001..)
eval/            precision/recall + latency script
tests/           unit tests; tests/integration needs a running Kafka
data/            gitignored runtime data (Chroma, SQLite), always rebuildable
```

## Conventions

- Python 3.11+, `src/` layout, package `agent_mesh`. Each service runs with
  `python -m agent_mesh.<service>`.
- Config goes through `config.py` (pydantic-settings). Don't scatter `os.environ`.
- Rule and window logic are pure functions, so they're easy to unit test.
- Comments explain *why*, not what. Only add an abstraction once it's needed twice.
- Ruff for lint and format, pytest for tests.
- Small commits with conventional prefixes (`feat`, `fix`, `build`, `docs`,
  `test`, `chore`) and a scope where useful, e.g. `feat(detector): ...`.
- Work happens in stages. After each stage, stop, explain how to run and test
  it, and wait for the go-ahead.

## Commands

```
make up       start Kafka, wait for healthy, create topics (idempotent)
make down     stop Kafka, keep data
make reset    stop Kafka and delete all data, then start fresh
make logs     follow container logs
make topics   describe all topics
```

## Windows gotchas

- Run `make` from **Git Bash**. The Makefile exports `MSYS_NO_PATHCONV=1`,
  because otherwise Git Bash rewrites `/opt/kafka/...` into a Windows path
  before it reaches `docker.exe`.
- `*.sh` and `Makefile` must keep LF line endings (enforced by `.gitattributes`).
  A CRLF script fails inside the container.
- Plain `python` may be 3.9 on this machine, so create the venv with a 3.11
  interpreter.

## Stage status

1. Infrastructure: Kafka KRaft, topic script, Makefile — **done**
2. Transaction producer with injectable fraud patterns
3. Detector service (rules + per-customer window) + unit tests
4. Investigator agent (LangGraph + history tools)
5. Policy agent (LangGraph + RAG over Chroma)
6. Reliability: retries, DLQ, idempotency, manual commits, structured logs
7. FastAPI + Streamlit dashboard
8. Evaluation: precision/recall + end-to-end latency
9. Polish: README, diagram, CI
