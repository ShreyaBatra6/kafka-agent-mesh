# Kafka Agent Mesh

An event-driven multi-agent system where LangGraph agents communicate only
through Kafka topics to investigate suspicious payment transactions.

> Work in progress, built in stages. The full README (architecture diagram,
> eval results, design decisions) arrives in the final stage. See
> [CLAUDE.md](CLAUDE.md) for the current architecture and conventions.

## Quick start (so far)

Requires Docker and GNU make (on Windows, run make from Git Bash).

```bash
make up                                          # start Kafka (KRaft) and create topics
make install PYTHON=python3.11 EXTRAS=dev,groq,dashboard   # project, dev tools, Groq, dashboard
cp .env.example .env                             # pick LLM_PROVIDER (default: local Ollama)
make test                                        # unit tests (no network, fake LLMs)
make ingest                                      # embed policies/ into a local Chroma index
make detector                        # terminal 1: rules over transactions -> alerts
make investigator                    # terminal 2: LLM agent, alerts -> investigations
make policy                          # terminal 3: LLM + RAG, investigations -> decisions
make producer                        # terminal 4: stream synthetic card transactions
make inject PATTERN=velocity_burst   # terminal 5: play one fraud pattern
make dlq                             # what failed and why; `make dlq-replay` after a fix
make api                             # http://127.0.0.1:8000/docs
make dashboard                       # http://127.0.0.1:8501
make eval                            # with the agents running: precision/recall + latency
make down                            # stop (data kept); `make reset` wipes everything
```

Fraud patterns: `velocity_burst` (card testing), `country_hopping` (cloned
card), `unusual_amount` (account-takeover cash-out). Settings are in
[.env.example](.env.example).
