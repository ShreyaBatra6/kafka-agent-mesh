# Kafka Agent Mesh — developer commands. Run `make` to list them.
# On Windows, run make from Git Bash (recipes use POSIX sh).

COMPOSE := docker compose

# Git Bash rewrites arguments that look like Unix paths (e.g. /opt/kafka/...)
# into Windows paths before they reach docker.exe. Turn that off.
export MSYS_NO_PATHCONV := 1

.DEFAULT_GOAL := help
.PHONY: help up down reset logs topics

help: ## List available commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-8s %s\n", $$1, $$2}'

up: ## Start Kafka, wait until healthy, create topics
	$(COMPOSE) up -d --wait kafka
	$(COMPOSE) run --rm kafka-init

down: ## Stop Kafka (data is kept in the volume)
	$(COMPOSE) down

reset: ## Stop Kafka, DELETE all data, start fresh
	$(COMPOSE) down --volumes
	$(MAKE) up

logs: ## Follow Kafka logs (Ctrl+C to stop)
	$(COMPOSE) logs -f --tail=100

topics: ## Describe all topics (partitions, leader, config)
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --exclude-internal
