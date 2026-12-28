.DEFAULT_GOAL := help
COMPOSE := docker compose
PYTHON ?= python3

.PHONY: help env up up-monitoring down load test lint integration benchmark kind-up kind-down

help: ## List the targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed -E 's/:.*## /\t/' | expand -t 16

env: ## Create .env and the local Kubernetes secrets with random passwords
	@./scripts/generate-secrets.sh .env.example .env
	@./scripts/generate-secrets.sh k8s/secrets.env.example k8s/overlays/local/secrets.env

up: env ## Build and start the pipeline
	$(COMPOSE) up -d --build --wait ml-server inference-consumer db-consumer

up-monitoring: up ## Also start Prometheus (:9090) and Grafana (:3000)
	$(COMPOSE) --profile monitoring up -d prometheus grafana kafka-exporter

load: ## Send images, e.g. make load NUM_IMAGES=500 IMAGES_PER_SECOND=20
	$(COMPOSE) run --build --rm -e NUM_IMAGES -e IMAGES_PER_SECOND camera

down: ## Stop everything and keep the data (add -v by hand to delete it)
	$(COMPOSE) --profile monitoring --profile load down

lint: ## Check formatting and lint rules
	ruff check .
	ruff format --check .

test: ## Run the unit tests
	$(PYTHON) -m pytest tests/unit

integration: ## Run the integration tests against a running stack
	$(PYTHON) -m pytest tests/integration

benchmark: ## Measure throughput, latency and failure recovery
	$(PYTHON) benchmarks/run.py

kind-up: env ## Deploy to a local kind cluster
	./scripts/kind-deploy.sh

kind-down: ## Delete the kind cluster
	kind delete cluster --name iot-pipeline
