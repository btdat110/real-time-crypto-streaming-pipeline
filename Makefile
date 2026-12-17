SHELL := /bin/bash
COMPOSE := docker compose

.DEFAULT_GOAL := help

.PHONY: help env up down ps logs check reset reset-db

help: ## List available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

env: ## Create .env from .env.example (does not overwrite)
	@test -f .env && echo ".env already exists" || (cp .env.example .env && echo "Created .env, now change the passwords in it")

LONG_RUNNING := kafka minio postgres grafana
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
