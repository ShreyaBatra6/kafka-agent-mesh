# Kafka Agent Mesh

An event-driven multi-agent system where LangGraph agents communicate only
through Kafka topics to investigate suspicious payment transactions.

> Work in progress, built in stages. The full README (architecture diagram,
> eval results, design decisions) arrives in the final stage. See
> [CLAUDE.md](CLAUDE.md) for the current architecture and conventions.

## Quick start (so far)

Requires Docker and GNU make (on Windows, run make from Git Bash).

```bash
make up       # start Kafka (KRaft) and create topics
make topics   # inspect them
make down     # stop (data kept); `make reset` wipes everything
```
