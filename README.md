# Kafka Agent Mesh

[![CI](https://github.com/ShreyaBatra6/kafka-agent-mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/ShreyaBatra6/kafka-agent-mesh/actions/workflows/ci.yml)

An event-driven fraud-investigation system: cheap rules screen every card
payment, and two LangGraph agents investigate and decide on the suspicious
ones. Every service talks **only through Kafka topics**. Runs entirely free:
a local LLM (Ollama) or Groq's free tier, local embeddings, a single-broker
Kafka in Docker.

![Dashboard: live alerts, agent decisions with their explanations, consumer lag per agent](docs/dashboard.png)

*The dashboard on a real run: a country-hopping fraud BLOCKed with the
investigator's evidence and the cited policy sections, 2.5 s after the
payment entered Kafka.*

## The problem

Card issuers have to screen every payment within seconds.

- **Rules** are fast and cheap, but noisy: a rule that catches card testing
  also flags a customer buying concert tickets in a hurry.
- **LLM agents** can investigate like an analyst (look up history, weigh
  evidence, apply written policy), but they are slow, cost money per call,
  hit rate limits and are not deterministic.

This project combines the two and treats reliability as a first-class concern:

1. A **detector** applies rules to every transaction in ~30 ms. About 1 in
   1,000 normal payments becomes an alert.
2. An **investigator agent** gathers evidence with tools and produces a
   calibrated risk score, a hypothesis and concrete evidence.
3. A **policy agent** retrieves the relevant written policy (RAG) and decides
   **BLOCK / REVIEW / ALLOW**, citing the sections it relied on. Deterministic
   guardrails bound what the LLM is allowed to decide.

Because the services share nothing but Kafka, each can be scaled, restarted,
replayed or replaced independently. A failure in one never loses data in another.

## Architecture

```mermaid
flowchart LR
    P[Producer<br/>synthetic card traffic<br/>+ injectable fraud] --> T[(transactions)]
    T --> D[Detector<br/>rules, no LLM]
    D --> A[(alerts)]
    A --> I[Investigator agent<br/>LangGraph + tools]
    T -. history view .-> I
    I --> V[(investigations)]
    V --> PO[Policy agent<br/>LangGraph + RAG]
    C[(Chroma<br/>policy sections)] -. retrieve .-> PO
    PO --> DEC[(decisions)]
    D -. failures .-> Q[(dlq)]
    I -. failures .-> Q
    PO -. failures .-> Q
    A --> API[FastAPI<br/>read model]
    DEC --> API
    Q --> API
    API --> UI[Streamlit dashboard]
```

| Topic | Key | Partitions | Produced by | Consumed by | Retention |
|---|---|---|---|---|---|
| `transactions` | customer_id | 3 | producer | detector, investigator (history view) | 1 day |
| `alerts` | customer_id | 3 | detector | investigator, API | 7 days |
| `investigations` | customer_id | 3 | investigator | policy agent | 7 days |
| `decisions` | customer_id | 3 | policy agent | API, evaluation | 7 days |
| `dlq` | original key | 1 | any service | API, `make dlq` | 14 days |

Every message is a Pydantic model ([schemas.py](src/agent_mesh/schemas.py)),
and each event embeds its parent, so one `Decision` carries the full chain
(transactions → alert → investigation → decision) as an audit record.

**One payment's journey** (the card in the screenshot):

1. Three payments in Vietnam, Brazil and Argentina within two minutes, from a
   device the customer has never used.
2. The detector's `country_hopping` rule fires: **alert after 0.03 s**.
3. The investigator calls `get_customer_profile`, which reports "NEW device
   never seen in the baseline" and three new countries. **Risk 0.90**.
4. The policy agent retrieves POL-003 (impossible travel) and POL-002 (card
   testing) and decides **BLOCK**, citing POL-003 §1 and POL-002 §2.
5. **2.5 s end to end**, measured from the payment's Kafka record timestamp.

## Quick start

**Prerequisites:** Docker, Python 3.11+, GNU make (on Windows, run make from
Git Bash), and an LLM: either [Ollama](https://ollama.com) with
`ollama pull llama3.2:3b`, or a free [Groq API key](https://console.groq.com/keys).

```bash
make up                                            # Kafka (KRaft) + topics
make install PYTHON=python3.11 EXTRAS=dev,groq,dashboard
cp .env.example .env                               # set LLM_PROVIDER (+ GROQ_API_KEY)
make ingest                                        # embed policies/ into Chroma
make test                                          # 150+ unit tests, no network needed
```

Then, in separate terminals:

```bash
make detector                         # rules: transactions -> alerts
make investigator                     # agent: alerts -> investigations
make policy                           # agent + RAG: investigations -> decisions
make api                              # http://127.0.0.1:8000/docs
make dashboard                        # http://127.0.0.1:8501
PRODUCER_RATE=2 make producer         # synthetic traffic (let it build baselines ~10 min)
make inject PATTERN=velocity_burst    # or country_hopping, unusual_amount
```

Other useful commands: `make dlq` (what failed and why), `make dlq-replay`
(reprocess after fixing the cause), `make topics`, `make reset` (wipe all
data), `make help`.

## Evaluation

`make eval` measures the whole pipeline end to end, with the agents running:

- **Labelled scenarios** with ground truth that never goes into Kafka:
  the three fraud patterns, **hard negatives** (legitimate behaviour that
  deliberately trips a rule: a shopping spree on the customer's own device; a
  big spender repeating an earlier, larger purchase), and normal traffic. Each
  scenario gets its own customer with a 72-hour baseline.
- **Precision and recall under two definitions**: *auto-block* (BLOCK only)
  and *flagged* (BLOCK or REVIEW), plus a per-kind table of "did the system do
  what the policy intends". Amount-only fraud is meant to go to a human
  (REVIEW), because no data distinguishes it from a genuine big purchase.
- **Latency per stage**, from the trigger's Kafka record timestamp.
- Alerts that are never decided count as **failed**, never silently dropped.

**Smoke run** (5 scenarios, Groq `openai/gpt-oss-20b`; this proves the harness
works but is too small to quote as a result):

| kind | outcome | intended |
|---|---|---|
| velocity_burst (fraud) | BLOCK | BLOCK ✓ |
| country_hopping (fraud) | BLOCK | BLOCK ✓ |
| unusual_amount (fraud) | REVIEW | REVIEW ✓ |
| normal × 2 | no alert | no alert ✓ |

Detection took ~0.03 s and a typical decision ~3 s end to end. One decision
took 24 s because a Groq `400` and two per-minute rate limits were retried with
backoff. Nothing was lost.

Full results: [eval/results.md](eval/results.md), produced by `make eval`
(30 scenarios, about 20 LLM-investigated alerts).

## Design decisions

**Kafka and data flow**
- Every message is keyed by `customer_id`: per-customer ordering, so the
  detector's in-memory window stays correct when scaled out.
- Rules use **event time**, so replays and slow consumers give identical results.
- **Read models are views built from Kafka** (`TopicView`): the investigator's
  customer history and the API's read model read whole topics with `assign()`,
  no consumer group and no commits, and are rebuilt on restart.
- **CQRS**: agents write events; the API only reads. `/health` reports
  *readiness* (503 until the read model has caught up).

**Reliability** ([reliability.py](src/agent_mesh/reliability.py), [kafka.py](src/agent_mesh/kafka.py))
- **At-least-once delivery + idempotent consumers = effectively-once
  processing.** Order per message: process → publish → confirm delivery →
  mark processed (SQLite) → commit the offset.
- **Deterministic IDs** (`uuid5` of the parent) make every redo
  deduplicable downstream.
- **Three error classes**: invalid message → DLQ immediately; transient (rate
  limit, timeout, malformed LLM output) → retry with exponential backoff and
  jitter, then DLQ; fatal (bad credentials, unknown model) → stop the service,
  commit nothing. A misconfiguration must not dead-letter the whole stream.
- One retry policy: provider SDK retries are off and every LLM request has a timeout.
- Graceful shutdown on SIGINT/SIGTERM; `max.poll.interval.ms` sized for retry backoff.

**Agents** ([investigator/](src/agent_mesh/investigator/), [policy/](src/agent_mesh/policy/))
- **Agent where the path is open, workflow where it is known**: the
  investigator loops over tools (budget of 3 rounds); the policy step is a
  fixed `retrieve → decide → guard` graph.
- **Signals are computed in code, interpreted by the LLM**: tools say "NEW
  device never seen in the baseline" rather than handing the model raw rows.
- **Risk is calibrated by independent signals**: amount-only anomalies land
  in the "human should verify" band.
- **The LLM decides; code bounds it.** Citations must be sections that were
  actually retrieved, and BLOCK/ALLOW are only permitted inside the policy's
  risk bands. This is also the prompt-injection defence.
- The LLM fills only judgment fields; IDs, timestamps and citation titles are set by code.
- Strict JSON-schema structured output; scripted fake LLMs in tests.

**RAG** ([knowledge.py](src/agent_mesh/policy/knowledge.py))
- Section-level chunks with contextual headers, local MiniLM embeddings,
  embedded Chroma (telemetry off).
- **Parent-document retrieval**: match on sections, return whole policies, so
  a rule never arrives without its exceptions. Core rules are pinned.

## Things that broke (and what they taught)

| Symptom | Cause | Fix |
|---|---|---|
| Card testing judged "subscription renewals" (risk 0.15) | The profile's baseline included the fraud burst itself | Baseline excludes the last 15 min; tools name NEW devices/countries |
| A harmless purchase sent to REVIEW | Its ALLOW exception ranked 5th in retrieval and was cut off | Parent-document retrieval; regression test with real embeddings |
| DLQ replay cycled one message ~300,000 times | Replay re-read the dead letters its own replays created | Replay only up to the DLQ's end offsets at start; never replay poison |
| Same evidence fired a rule twice | Cooldown (5 min) shorter than the rule's window (10 min) | Cooldown ≥ longest window, found by backtesting 2 h of traffic |
| ~10 false alerts/min from normal traffic | Unrealistic generator: 1 in 4 purchases were flights | Model everyday vs big-ticket spend; tuned by simulation |
| Groq rejected the structured output | Function calling: `gpt-oss` named the schema tool `findings` | Strict `json_schema` structured output |
| p95 latency below the mean | Percentile index rounded down (small samples) | Shared nearest-rank `percentile()` |
| Rich tracebacks could print API keys | structlog's default traceback shows local variables | Plain tracebacks |

## Limitations

- Synthetic data, generated by the same behavioural model the rules were tuned
  on, so the rule stage is flattered. Evaluation sample sizes are small.
- LLM output varies between runs, even at temperature 0.
- The detector's state and the processed-ID stores are per instance:
  partitions moving after a rebalance start with empty windows. Deterministic
  IDs catch the duplicates that slip through.
- The free Groq tier (8K tokens/min) limits throughput to about 1–2 alerts per minute.
- One incident can raise alerts on two rules; there is no case grouping.
- The API and dashboard have no authentication (bound to localhost).

## Future work

- Kafka Streams-style state stores (changelog topics) for the detector's
  windows; a shared idempotency store.
- Group alerts into cases; let an analyst's REVIEW outcome feed back into the
  evaluation and rule tuning.
- A circuit breaker that pauses consumption during an LLM outage instead of
  dead-lettering.
- Schema Registry with Avro/Protobuf and compatibility checks.
- Metrics and tracing (Prometheus/OpenTelemetry) alongside the structured logs.
- Containerise the services and run several instances of each.

## Project layout

```
docker-compose.yml, Makefile, scripts/   Kafka (KRaft) + topic creation
policies/                                POL-001..006 fraud policy documents
src/agent_mesh/
  schemas.py, config.py, kafka.py, reliability.py, topic_view.py, llm.py, log.py
  producer/ detector/ investigator/ policy/ api/ dashboard/ evaluation/
tests/                                   unit tests (fake Kafka, scripted LLMs)
.github/workflows/ci.yml                 lint + tests on every push
CLAUDE.md                                architecture rules and engineering notes
```
