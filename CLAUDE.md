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
  kafka.py       Publisher (publish + confirm delivery), consumer factory (manual
                 commits), run_worker() (handle -> commit; failure -> DLQ -> commit;
                 fatal -> stop without commit)
  reliability.py parse_event (-> PoisonMessage), call_with_retries (backoff + jitter,
                 fatal = 401/403/404), dead_letter(), ProcessedStore (SQLite, data/)
  dlq.py         `python -m agent_mesh.dlq [replay]`: summarise / replay dead letters
  shutdown.py    SIGINT/SIGTERM/SIGBREAK -> Event; loops use stop.wait(), never time.sleep()
  log.py         structlog: JSON (or console) lines with per-message context
  llm.py         get_chat_model() provider factory (SDK retries off, timeouts on)
  producer/      generator.py (pure: customers, normal traffic, fraud PATTERNS),
                 service.py (run/inject loops), __main__.py (CLI)
  detector/      rules.py (pure rules + RuleConfig thresholds), engine.py (per-customer
                 windows, cooldown, alert creation), service.py (consume -> engine -> publish)
  investigator/  history.py (view of `transactions`: assign() ALL partitions from the start,
                 no group, no commits; reports when caught up), tools.py (profile + recent
                 transactions; signals computed in code), prompts.py, graph.py (LangGraph:
                 investigate <-> tools, budget 3, then conclude -> Findings), service.py
  policy/        knowledge.py (markdown -> section chunks 'POL-002 §2' -> Chroma; search =
                 parent-document retrieval + pinned POL-001 §2/§3), guardrails.py (citation
                 checks + risk bands in code), prompts.py, graph.py (workflow: retrieve ->
                 decide -> guard), service.py; `python -m agent_mesh.policy ingest`
  topic_view.py  TopicView: read whole topics into memory (assign all partitions, from the
                 beginning, no group, no commits) + caught-up signal. Used by the
                 investigator's history and the API's read model.
  api/           read_model.py (CQRS read side: alerts/decisions/DLQ by ID, bounded,
                 time-sorted), kafka_probe.py (admin API: lag, group state, topic sizes),
                 app.py (create_app(model, probe, view): /health /stats /decisions /alerts /dlq)
  dashboard/     app.py: Streamlit, reads only the API (.streamlit/config.toml)
  evaluation/    scenarios.py (labelled fraud / hard negatives / normal, eval_ customers),
                 metrics.py (pure: outcome, precision/recall, report), __main__.py (runner)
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

### Reliability (don't break these)
- Delivery is at-least-once; processing is effectively-once through
  idempotency. Consumer handler order: parse_event -> bind IDs -> skip if in
  ProcessedStore -> work (LLM via call_with_retries) -> publish -> confirm()
  -> mark processed. run_worker commits the offset last. Never commit, or
  mark processed, before the output's delivery is confirmed.
- Error classes: invalid message -> PoisonMessage -> DLQ; transient -> retry
  with backoff -> DLQ; fatal (401/403/404, DeliveryError) -> stop the service
  with nothing committed. Don't let a misconfiguration dead-letter every message.
- All retrying lives in call_with_retries. Provider SDK retries stay off
  (max_retries=0); every LLM request has a timeout.
- Output IDs stay deterministic (derived_id), so redos are deduplicated
  downstream even if a ProcessedStore misses them.
- max.poll.interval.ms (10 min) must exceed the worst-case retry time per message.
- Log context: run_worker clears it per message; handlers use
  bind_contextvars (not a `with` block) so IDs survive into the dead-letter log.
  Business events are logged with fields (`log.info("decided", verdict=...)`).
- Console tracebacks are plain: rich tracebacks print local variables
  (including API keys).
- DLQ replay reads only up to the DLQ's end offsets taken at start and never
  replays PoisonMessage letters. Without both guards, a replay fed on its own
  failures and looped one message ~300,000 times.
- `make reset` clears Kafka *and* data/processed-*.sqlite3; they belong together.

### API and dashboard
- The API never writes to Kafka. Its read model is stored by event ID
  (duplicates overwrite) and lists sort by created_at: partitions interleave,
  so arrival order is not chronological.
- /health is readiness: 503 until the read model has caught up, or if Kafka is
  unreachable.
- Lag = latest offset - committed offset per partition (earliest if nothing
  committed yet). 0 members + rising lag = agent down.
- API and dashboard bind to 127.0.0.1 (no authentication).
- Dashboard reads only the API. Charts: lag lines use palette slots 1-3
  (blue/orange/aqua) fixed per agent, with dark-surface steps in dark mode,
  validated with the dataviz validator. Verdicts use status colours (red, orange,
  green) on icons, always with a text label; red is reserved for BLOCK, so the
  theme accent is blue.
- Render and look at the dashboard after UI changes (Playwright + Edge
  headless screenshots worked well; plain `msedge --screenshot` captures
  Streamlit's loading skeleton).

### Evaluation
- Ground truth lives only in evaluation/scenarios.py, never in Kafka.
  Evaluation customers use the `eval_` prefix and get a back-dated 72 h baseline.
- Hard negatives (legitimate behaviour that trips a rule) are what make
  precision meaningful. tests/test_eval_scenarios.py checks offline that every
  fraud and hard-negative scenario really trips the detector.
- Report both definitions: auto-block (BLOCK) and flagged (BLOCK or REVIEW),
  plus the per-kind "as intended" table. amount-only fraud -> REVIEW is intended.
- Latency is measured from the trigger's Kafka record timestamp. Scenarios are
  spaced (default 30 s) so the numbers reflect processing, not queueing behind
  the LLM rate limit.
- Cost: ~5.5K Groq tokens per alert. The default run (12 fraud + 8 hard negatives
  + 10 normal) is ~20 alerts, ~110K tokens. Run it with a fresh daily quota.

### LLM agents
- The LLM fills only judgment fields (e.g. `Findings`). IDs, timestamps,
  provenance and embedded parents are set by code.
- Compute signals in code (tools return "NEW device never seen in the baseline")
  and let the LLM interpret them. Never make it do set comparisons or arithmetic
  over raw rows. Baselines exclude the suspicious window itself.
- Risk is calibrated by how many independent signals agree. Amount-only
  anomalies score 0.4-0.7 by design (indistinguishable from a genuine big
  purchase, so a human should verify). Don't tune prompts to one test case.
- LLM steps are injected into `build_graph`, so tests use scripted fakes. A
  fake must return a fresh message on every call, because LangGraph's
  `add_messages` replaces messages that share an ID instead of appending.
- Structured-output settings per provider live in `llm.STRUCTURED_OUTPUT`.
  For Groq it's json_schema with strict=True: function calling made gpt-oss
  misname the tool, and non-strict json_schema once dropped required fields.
- Docstrings and field descriptions of LLM-facing Pydantic models are sent to
  the model. Write them as instructions; developer notes go in comments.
- Output is not deterministic even at temperature 0 (reasoning models). Check
  prompt changes with repeated runs, not one.
- Groq free tier (as of 2026-11): 8K tokens/min, 1,000 requests/day. One
  investigation is ~3.5-4.5K tokens and one decision ~1.3K, so at most ~1-2
  alerts per minute. Keep the alert rate low for live demos (PRODUCER_RATE=2)
  and use Ollama for long runs.

### Policy agent (RAG)
- Policies live in `policies/POL-NNN-*.md`: `# POL-NNN: Title` then numbered
  `## N. Heading` sections. Each section is one citable chunk. After editing a
  policy, run `make ingest` (it rebuilds the index from scratch).
- Retrieval matches on sections but returns whole policies (parent-document
  retrieval), so rules always arrive with their exceptions. POL-001 §2/§3
  (risk bands, when in doubt) are pinned and always in context.
- The LLM decides; `guardrails.py` bounds it: citations must be retrieved
  sections, no valid citation -> REVIEW, BLOCK needs risk >= 0.7, ALLOW needs
  < 0.4. Guardrail thresholds must match POL-001 §2's text.
- Citation titles and headings are filled by code from the retrieved chunks.
- chromadb and sentence-transformers are imported lazily (PyTorch is slow to
  import), so unit tests stay fast. Retrieval quality is tested with real
  embeddings under `pytest -m slow` (`make test-slow`).
- Latency (stage 8): measure end-to-end from the Kafka record timestamp of
  the triggering transaction (when it entered the pipeline), not from its
  event time. In one run the injector itself sent a payment 26 s late, which
  inflated an event-time measurement while the pipeline took ~3 s.
- Per-rule cooldown means one incident can raise alerts on two different
  rules (e.g. country_hopping, then unusual_amount on the last hop). That's
  intended; grouping alerts into cases is future work.
- CI on Linux must install CPU-only PyTorch first
  (`--index-url https://download.pytorch.org/whl/cpu`), or pip pulls the
  ~2.5 GB CUDA build.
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
make install  create .venv (PYTHON="py -V:Astral/CPython3.11.17" on this machine;
              EXTRAS=dev,groq to include the Groq provider)
make test / make lint / make fmt
make producer                                   stream transactions
make inject PATTERN=velocity_burst [CUSTOMER=cust_0042]
make detector                                   transactions -> alerts
make investigator                               alerts -> investigations (LLM)
make ingest                                     rebuild policy index (after editing policies/)
make policy                                     investigations -> decisions (LLM + RAG)
make test-slow                                  retrieval-quality tests, real embeddings
make dlq / make dlq-replay                      inspect / replay dead letters
make api                                        http://127.0.0.1:8000 (docs at /docs)
make dashboard                                  http://127.0.0.1:8501 (EXTRAS=...,dashboard)
make eval [EVAL_ARGS="--per-fraud-kind 2"]      end-to-end evaluation -> eval/results.md
LOG_FORMAT=console make investigator            readable logs instead of JSON lines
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
4. Investigator agent (LangGraph + history tools) — **done**
5. Policy agent (LangGraph + RAG over Chroma) — **done**
6. Reliability: retries, DLQ, idempotency, manual commits, structured logs — **done**
7. FastAPI + Streamlit dashboard — **done**
8. Evaluation: precision/recall + end-to-end latency — **done** (harness verified with a
   small smoke run; full `make eval` pending a fresh Groq daily quota)
9. Polish: README, diagram, CI — **done** (CI steps verified locally in a
   python:3.11-slim container; README results section to be updated from
   eval/results.md after the full `make eval`)

## CI

`.github/workflows/ci.yml`: separate lint (ruff check + format --check) and
test jobs on Python 3.11. Tests need no Kafka, LLM or secrets. CPU-only
PyTorch is installed before the project. To rehearse CI locally, run the
same steps in `python:3.11-slim` with a copy of the repo (without .venv).
