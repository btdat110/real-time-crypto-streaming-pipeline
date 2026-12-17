SHELL := /bin/bash
COMPOSE := docker compose

.DEFAULT_GOAL := help

.PHONY: help env up down ps logs check reset reset-db test test-unit test-integration lint consume dlq

help: ## List available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

env: ## Create .env from .env.example (does not overwrite)
	@test -f .env && echo ".env already exists" || (cp .env.example .env && echo "Created .env, now change the passwords in it")

LONG_RUNNING := kafka minio postgres grafana producer
INIT_JOBS := kafka-init minio-init

up: ## Build images and start the stack
	$(COMPOSE) up -d --build
# `up --wait` reports a one-shot job that exited (even with code 0) as a
# failure, so wait for the jobs' exit codes and the services' health separately.
	$(COMPOSE) wait $(INIT_JOBS)
	$(COMPOSE) up -d --wait $(LONG_RUNNING)

down: ## Stop the stack, keep the data volumes
	$(COMPOSE) down

ps: ## Show container status
	$(COMPOSE) ps -a

logs: ## Follow logs of all services (make logs s=kafka for one)
	$(COMPOSE) logs -f --tail=100 $(s)

check: ## Verify that the infrastructure is healthy and configured
	@bash scripts/check_infra.sh

reset: ## Stop the stack and DELETE all data volumes
	$(COMPOSE) down -v

reset-db: ## Recreate only the Postgres volume (re-runs database/initdb)
	$(COMPOSE) rm -sfv postgres
	docker volume rm $$( $(COMPOSE) config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])')_postgres-data
	$(COMPOSE) up -d --wait postgres

# Tests and lint run in a Python 3.11 container, the same version as the
# services, so the host Python version does not matter.
PY_IMAGE := python:3.11.18-slim-bookworm
PY_RUN := docker run --rm -v $(CURDIR):/repo -w /repo -e PIP_DISABLE_PIP_VERSION_CHECK=1 -e PIP_ROOT_USER_ACTION=ignore
PY_SETUP := pip install -q -r requirements-dev.txt

test-unit: ## Run unit tests (no running stack needed)
	$(PY_RUN) $(PY_IMAGE) sh -c "$(PY_SETUP) && python -m pytest -m 'not integration' $(args)"

test-integration: ## Run integration tests against the running stack
	$(PY_RUN) --network $$( $(COMPOSE) config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])')_default \
		--env-file .env -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
		$(PY_IMAGE) sh -c "$(PY_SETUP) && python -m pytest -m integration $(args)"

test: test-unit test-integration ## Run all tests

lint: ## Run ruff
	$(PY_RUN) $(PY_IMAGE) sh -c "$(PY_SETUP) && ruff check . && ruff format --check ."

consume: ## Print the latest messages of the trades topic (n=10)
	docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic $$(grep ^KAFKA_TRADES_TOPIC .env | cut -d= -f2) --from-beginning --max-messages $(or $(n),10) \
		--property print.key=true --property print.partition=true --timeout-ms 10000

dlq: ## Print messages of the dead-letter topic (n=10)
	docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic $$(grep ^KAFKA_DLQ_TOPIC .env | cut -d= -f2) --from-beginning --max-messages $(or $(n),10) \
		--timeout-ms 10000
