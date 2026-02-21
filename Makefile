# Makefile — SentinelX project shortcuts
# Usage: make <target>

.PHONY: up down logs preload topics test test-integration build

## Start all services (Kafka + Zookeeper + schema-registry + kafka-ui + AI services)
up:
	docker compose up -d

## Tear everything down (preserves volumes)
down:
	docker compose down

## Tear down AND remove all volumes (full reset)
down-v:
	docker compose down -v

## Tail logs from all containers
logs:
	docker compose logs -f

## Run only the model preload container (downloads HF models into cache volume)
preload:
	docker compose run --rm init-models

## Create all Kafka topics (requires Kafka to be running)
topics:
	python scripts/create_topics.py

## Start monitoring stack (Prometheus + Grafana)
monitoring:
	docker compose -f docker-compose.yml -f monitoring/docker-compose.monitoring.yml up -d prometheus grafana

## Run unit tests (fast — no models, no Kafka required)
test:
	pytest -m "not integration and not e2e" -v tests/

## Run integration tests (slow — loads HuggingFace models locally)
test-integration:
	pytest -m integration -v tests/integration/

## Build all service images
build:
	docker compose build

## Start only the core Kafka stack (no AI services)
kafka:
	docker compose up -d zookeeper kafka schema-registry kafka-ui

## Show all running containers
ps:
	docker compose ps
