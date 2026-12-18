SHELL := /bin/bash
COMPOSE := docker compose

.DEFAULT_GOAL := help

.PHONY: help env up down ps logs check reset reset-db test test-unit test-integration test-spark lint consume dlq spark-jars spark-image verify-binance lake-ls lake-stats check-dashboard reconcile failure-test bench

help: ## List available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

env: ## Create .env from .env.example (does not overwrite)
	@test -f .env && echo ".env already exists" || (cp .env.example .env && echo "Created .env, now change the passwords in it")

LONG_RUNNING := kafka minio postgres grafana producer spark
INIT_JOBS := kafka-init minio-init

up: spark-jars ## Build images and start the stack
	$(COMPOSE) up -d --build
# `up --wait` reports a one-shot job that exited (even with code 0) as a
# failure, so check the jobs' exit codes and the services' health separately.
# `docker wait` (unlike `compose wait`) also returns the exit code of a job
# that has already finished.
	@for job in $(INIT_JOBS); do \
		code=$$(docker wait $$($(COMPOSE) ps -a -q $$job)); \
		if [ "$$code" != 0 ]; then echo "$$job exited with $$code"; exit 1; fi; \
		echo "$$job finished"; \
	done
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
	$(PY_RUN) $(PY_IMAGE) sh -c "$(PY_SETUP) && python -m pytest tests/unit $(args)"

test-integration: ## Run integration tests against the running stack
	$(PY_RUN) --network $$( $(COMPOSE) config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])')_default \
		--env-file .env -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
		$(PY_IMAGE) sh -c "$(PY_SETUP) && python -m pytest tests/integration $(args)"

SPARK_IMAGE := crypto-pipeline/spark:0.1.0

spark-jars: ## Download the Spark jars into spark/jar-cache (skips cached ones)
	@bash scripts/fetch_spark_jars.sh

spark-image: spark-jars ## Build the Spark image
	$(COMPOSE) build spark

# Spark tests need Java and PySpark, so they run in the Spark image itself.
test-spark: ## Run Spark transformation and streaming tests
	docker run --rm -v $(CURDIR):/repo -w /repo --entrypoint sh $(SPARK_IMAGE) \
		-c "pip install -q --user pytest==9.2.0 && python -m pytest -p no:cacheprovider tests/spark $(args)"

test: test-unit test-spark test-integration ## Run all tests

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

COMPOSE_NETWORK = $$( $(COMPOSE) config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])')_default

verify-binance: ## Compare closed OHLCV windows in Postgres with Binance klines (minutes=30)
	$(PY_RUN) --network $(COMPOSE_NETWORK) --env-file .env $(PY_IMAGE) \
		sh -c "pip install -q 'psycopg[binary]==3.3.10' && python scripts/verify_against_binance.py --minutes $(or $(minutes),30)"

check-dashboard: ## Run every Grafana panel query through Grafana and fail on errors or empty results
	$(PY_RUN) --network $(COMPOSE_NETWORK) --env-file .env $(PY_IMAGE) python scripts/check_dashboard.py

lake-stats: ## Read the lake back through S3A: rows, files, duplicates, gaps
	docker run --rm --network $(COMPOSE_NETWORK) --env-file .env -e TZ=UTC \
		-e SPARK_DB_USER=unused -e SPARK_DB_PASSWORD=unused \
		-e PYTHONPATH=/repo -v $(CURDIR):/repo -w /repo --entrypoint python $(SPARK_IMAGE) scripts/inspect_lake.py

bench: ## Throughput/latency benchmark (stack must run with PRODUCER_SOURCE=sample)
	python3 benchmarks/run_benchmark.py $(args)

failure-test: ## Break Spark, Postgres, Kafka and MinIO in turn, then reconcile lake and Postgres
	python3 scripts/failure_tests.py $(args)

reconcile: ## Recompute closed windows from the lake and compare with Postgres, column by column
	docker run --rm --network $(COMPOSE_NETWORK) --env-file .env -e TZ=UTC \
		-e SPARK_DB_USER=unused -e SPARK_DB_PASSWORD=unused \
		-e PYTHONPATH=/repo -v $(CURDIR):/repo -w /repo --entrypoint python $(SPARK_IMAGE) \
		scripts/reconcile_lake_postgres.py

lake-ls: ## List raw Parquet files in the data lake with sizes
	@set -a; source .env; set +a; \
		docker exec -e "MC_HOST_lake=http://$$MINIO_ROOT_USER:$$MINIO_ROOT_PASSWORD@localhost:9000" minio \
		mc ls --recursive "lake/$$MINIO_BUCKET/$$LAKE_RAW_PREFIX"
