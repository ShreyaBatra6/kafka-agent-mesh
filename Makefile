# Kafka Agent Mesh — developer commands. Run `make` to list them.
# On Windows, run make from Git Bash (recipes use POSIX sh).

COMPOSE := docker compose

# Interpreter used only to create the venv (needs 3.11+). Override it, e.g.
#   make install PYTHON="py -V:Astral/CPython3.11.17"
PYTHON ?= python3
# Optional extras to install, e.g. make install EXTRAS=dev,groq
EXTRAS ?= dev
ifeq ($(OS),Windows_NT)
  VENV_PY := .venv/Scripts/python.exe
else
  VENV_PY := .venv/bin/python
endif

# Git Bash rewrites arguments that look like Unix paths (e.g. /opt/kafka/...)
# into Windows paths before they reach docker.exe. Turn that off.
export MSYS_NO_PATHCONV := 1

.DEFAULT_GOAL := help
.PHONY: help up down reset logs topics install test test-slow lint fmt producer inject detector investigator ingest policy dlq dlq-replay api dashboard eval

help: ## List available commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-8s %s\n", $$1, $$2}'

up: ## Start Kafka, wait until healthy, create topics
	$(COMPOSE) up -d --wait kafka
	$(COMPOSE) run --rm kafka-init

down: ## Stop Kafka (data is kept in the volume)
	$(COMPOSE) down

reset: ## Stop Kafka, DELETE all data (incl. processed-ID stores), start fresh
	$(COMPOSE) down --volumes
	rm -f data/processed-*.sqlite3
	$(MAKE) up

logs: ## Follow Kafka logs (Ctrl+C to stop)
	$(COMPOSE) logs -f --tail=100

topics: ## Describe all topics (partitions, leader, config)
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --exclude-internal

install: ## Create .venv and install the project (EXTRAS=dev,groq for Groq)
	$(PYTHON) -m venv .venv
	$(VENV_PY) -m pip install --upgrade pip
	$(VENV_PY) -m pip install -e ".[$(EXTRAS)]"

test: ## Run unit tests (fast, no network)
	$(VENV_PY) -m pytest

test-slow: ## Run retrieval-quality tests with real embeddings
	$(VENV_PY) -m pytest -m slow

lint: ## Check lint and formatting (what CI runs)
	$(VENV_PY) -m ruff check .
	$(VENV_PY) -m ruff format --check .

fmt: ## Auto-fix lint issues and format code
	$(VENV_PY) -m ruff check --fix .
	$(VENV_PY) -m ruff format .

producer: ## Stream transactions to Kafka (Ctrl+C to stop)
	$(VENV_PY) -m agent_mesh.producer

inject: ## Play one fraud pattern: make inject PATTERN=velocity_burst [CUSTOMER=cust_0042]
	$(VENV_PY) -m agent_mesh.producer inject $(PATTERN) $(if $(CUSTOMER),--customer $(CUSTOMER))

detector: ## Consume transactions, apply rules, publish alerts (Ctrl+C to stop)
	$(VENV_PY) -m agent_mesh.detector

investigator: ## LLM agent: alerts -> investigations (Ctrl+C to stop)
	$(VENV_PY) -m agent_mesh.investigator

ingest: ## (Re)build the policy index from policies/*.md
	$(VENV_PY) -m agent_mesh.policy ingest

policy: ## LLM + RAG: investigations -> decisions (Ctrl+C to stop)
	$(VENV_PY) -m agent_mesh.policy

dlq: ## Summarise the dead-letter queue
	$(VENV_PY) -m agent_mesh.dlq

dlq-replay: ## Re-publish dead letters to their source topics (after fixing the cause)
	$(VENV_PY) -m agent_mesh.dlq replay

api: ## Read-only API on http://127.0.0.1:8000 (docs at /docs)
	$(VENV_PY) -m agent_mesh.api

eval: ## End-to-end evaluation -> eval/results.md (agents must be running; EVAL_ARGS="--per-fraud-kind 2")
	$(VENV_PY) -m agent_mesh.evaluation $(EVAL_ARGS)

dashboard: ## Streamlit dashboard on http://localhost:8501 (needs EXTRAS=...,dashboard)
	$(VENV_PY) -m streamlit run src/agent_mesh/dashboard/app.py  # settings: .streamlit/config.toml
