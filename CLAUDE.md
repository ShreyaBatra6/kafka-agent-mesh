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
  shutdown.py    SIGINT/SIGTERM/SIGBREAK -> Event; loops use stop.wait(), never time.sleep()
  log.py         logging setup (structlog JSON in stage 6)
  llm.py         get_chat_model() provider factory
  reliability.py retry, DLQ, idempotency (stage 6)
  producer/      generator.py (pure: customers, normal traffic, fraud PATTERNS),
                 service.py (run/inject loops), __main__.py (CLI)
  detector/      rules.py (pure rules + RuleConfig thresholds), engine.py (per-customer
                 windows, cooldown, alert creation), service.py (consume -> engine -> publish)
  investigator/ policy/ api/ dashboard/
policies/        markdown policy docs (POL-001..)
eval/            precision/recall + latency script
tests/           unit tests; tests/integration needs a running Kafka
data/            gitignored runtime data (Chroma, SQLite), always rebuildable
```

## Conventions

- Python 3.11+, `src/` layout, package `agent_mesh`. Each service runs with
  `python -m agent_mesh.<service>`, split into `__main__.py` (CLI),
  `service.py` (Kafka loop) and pure logic modules that hold no Kafka code.
- Every service shuts down gracefully through `shutdown.install_stop_handler()`
  (producers flush; consumers commit and close).
- Generator realism and detector thresholds are tuned by backtesting the real
  generator through the real engine. `tests/test_engine.py::test_backtest_on_generated_traffic`
  guards the result: at least 90% of injected fraud caught and under 1 false
  alert per minute at 5 tx/s, because every alert costs LLM calls. Re-check it
  after changing any threshold or the generator.
- Detector rules use event time (transaction timestamps), never the wall clock.
  The detector cooldown must be at least as long as the longest rule window,
  or the same evidence fires the rule twice.
- Config goes through `config.py` (pydantic-settings). Don't scatter `os.environ`.
- Rule and window logic are pure functions, so they're easy to unit test.
- Comments explain *why*, not what. Only add an abstraction once it's needed twice.
- Ruff for lint and format, pytest for tests.
- Small commits with conventional prefixes (`feat`, `fix`, `build`, `docs`,
  `test`, `chore`) and a scope where useful, e.g. `feat(detector): ...`.
  The repo owner is the only author: never add `Co-Authored-By` or other
  AI attribution lines to commits or PRs.
- Work happens in stages. After each stage, stop, explain how to run and test
  it, and wait for the go-ahead.

## Commands

```
make up       start Kafka, wait for healthy, create topics (idempotent)
make down     stop Kafka, keep data
make reset    stop Kafka and delete all data, then start fresh
make logs     follow container logs
make topics   describe all topics
make install  create .venv (PYTHON="py -V:Astral/CPython3.11.17" on this machine)
make test / make lint / make fmt
make producer                                   stream transactions
make inject PATTERN=velocity_burst [CUSTOMER=cust_0042]
make detector                                   transactions -> alerts
```

## Windows gotchas

- Run `make` from **Git Bash**. The Makefile exports `MSYS_NO_PATHCONV=1`,
  because otherwise Git Bash rewrites `/opt/kafka/...` into a Windows path
  before it reaches `docker.exe`.
- `*.sh` and `Makefile` must keep LF line endings (enforced by `.gitattributes`).
  A CRLF script fails inside the container.
- Plain `python` may be 3.9 on this machine, so create the venv with a 3.11
  interpreter.
- The venv's `python.exe` on Windows is a launcher that starts the real
  interpreter as a child. Signals sent from Git Bash (`timeout -s INT`, `kill`)
  reach only the launcher, so to test shutdown use `CTRL_BREAK_EVENT` on a
  new process group.

## Stage status

1. Infrastructure: Kafka KRaft, topic script, Makefile — **done**
2. Transaction producer with injectable fraud patterns — **done**
3. Detector service (rules + per-customer window) + unit tests — **done**
4. Investigator agent (LangGraph + history tools)
5. Policy agent (LangGraph + RAG over Chroma)
6. Reliability: retries, DLQ, idempotency, manual commits, structured logs
7. FastAPI + Streamlit dashboard
8. Evaluation: precision/recall + end-to-end latency
9. Polish: README, diagram, CI
