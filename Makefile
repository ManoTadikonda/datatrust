# DataTrust developer commands. Run `make help` for the list.
#
# Everything here is local and free: no cloud resources, no billable APIs.

SHELL := /bin/bash
.DEFAULT_GOAL := help

VENV    := .venv
PY      := $(VENV)/bin/python
PYTEST  := $(VENV)/bin/pytest
RUFF    := $(VENV)/bin/ruff
MYPY    := $(VENV)/bin/mypy
UV      := $(shell command -v uv 2>/dev/null || echo $$HOME/.local/bin/uv)

# Docker Desktop does not always put its CLI on PATH.
DOCKER  := $(shell command -v docker 2>/dev/null || echo /Applications/Docker.app/Contents/Resources/bin/docker)
COMPOSE := $(DOCKER) compose

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# --- environment ------------------------------------------------------------

.PHONY: venv
venv: ## Create the virtualenv and install dev dependencies
	$(UV) venv --python 3.12
	$(UV) pip install -e ".[dev,dashboard]"

# --- quality ----------------------------------------------------------------

.PHONY: reinstall
reinstall: ## Refresh the editable install (needed after adding a subpackage)
	$(UV) pip install -e . --no-deps

.PHONY: lint
lint: ## Lint and check formatting
	$(RUFF) check src tests
	$(RUFF) format --check src tests

.PHONY: format
format: ## Apply formatting and autofixes
	$(RUFF) check --fix src tests
	$(RUFF) format src tests

.PHONY: typecheck
typecheck: ## Run mypy
	$(MYPY)

.PHONY: test
test: ## Run unit tests (no services required)
	$(PYTEST) tests/unit -q

.PHONY: test-integration
test-integration: ## Run integration tests (requires the stack to be up)
	$(PYTEST) tests/integration -q -m integration

.PHONY: test-all
test-all: ## Run every test
	$(PYTEST) -q

.PHONY: check
check: lint typecheck test ## Lint, typecheck, and unit test

# --- stack ------------------------------------------------------------------

.PHONY: up
up: ## Start the core stack (Postgres, Kafka, worker)
	$(COMPOSE) up -d --wait

.PHONY: up-dashboard
up-dashboard: ## Start the core stack plus the Streamlit dashboard
	$(COMPOSE) --profile dashboard up -d --wait

.PHONY: up-observability
up-observability: ## Start the core stack plus Prometheus and Grafana
	$(COMPOSE) --profile observability up -d --wait

.PHONY: down
down: ## Stop the stack, keeping data volumes
	$(COMPOSE) down

.PHONY: clean
clean: ## Stop the stack and delete its data volumes
	$(COMPOSE) down --volumes --remove-orphans

.PHONY: logs
logs: ## Tail the stack logs
	$(COMPOSE) logs -f --tail=100

.PHONY: ps
ps: ## Show stack status
	$(COMPOSE) ps

.PHONY: psql
psql: ## Open a psql shell on the running Postgres
	$(COMPOSE) exec postgres psql -U datatrust -d datatrust

# --- database ---------------------------------------------------------------

.PHONY: migrate
migrate: ## Apply the SQL migrations to the running Postgres
	$(PY) scripts/migrate.py

.PHONY: migrate-check
migrate-check: ## Parse the migrations without a server
	$(PY) scripts/migrate.py --check-only

# --- failure lab ------------------------------------------------------------

.PHONY: lab
lab: ## Run every Failure Lab scenario
	DATATRUST_LOG_LEVEL=ERROR $(VENV)/bin/datatrust lab run --scenario all

.PHONY: lab-verbose
lab-verbose: ## Run the Failure Lab, showing every assertion
	DATATRUST_LOG_LEVEL=ERROR $(VENV)/bin/datatrust lab run --scenario all --verbose

# --- verification -----------------------------------------------------------

.PHONY: verify
verify: ## Everything CI runs
	$(MAKE) lint
	$(MAKE) typecheck
	$(MAKE) test
	$(MAKE) migrate-check
	$(MAKE) lab
