# Kafka Agent Mesh

An event-driven multi-agent system where LangGraph agents communicate only
through Kafka topics to investigate suspicious payment transactions.

> Work in progress, built in stages. The full README (architecture diagram,
> eval results, design decisions) arrives in the final stage. See
> [CLAUDE.md](CLAUDE.md) for the current architecture and conventions.

## Quick start (so far)

Requires Docker and GNU make (on Windows, run make from Git Bash).

```bash
make up                              # start Kafka (KRaft) and create topics
make install PYTHON=python3.11       # create .venv with the project + dev tools
make test                            # unit tests
make detector                        # terminal 1: rules over transactions -> alerts
make producer                        # terminal 2: stream synthetic card transactions
make inject PATTERN=velocity_burst   # terminal 3: play one fraud pattern
make down                            # stop (data kept); `make reset` wipes everything
```

Fraud patterns: `velocity_burst` (card testing), `country_hopping` (cloned
card), `unusual_amount` (account-takeover cash-out). Settings are in
[.env.example](.env.example).
