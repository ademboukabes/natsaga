.PHONY: install format lint test test-unit test-integration example-up example-down bench clean help

# Configuration
PYTHON := .venv/bin/python
PIP := .venv/bin/pip
RUFF := .venv/bin/ruff
MYPY := .venv/bin/mypy
PYRIGHT := .venv/bin/pyright
PYTEST := .venv/bin/pytest

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Create virtual environment and install all dependencies
	python3 -m venv .venv
	$(PIP) install -e ".[all,dev]"
	@echo "Virtual environment created and dependencies installed. Run 'source .venv/bin/activate'."

format: ## Auto-format code and fix simple linting issues using ruff
	$(RUFF) check --fix .
	$(RUFF) format .

lint: ## Run linting (ruff) and strict type checking (mypy + pyright)
	$(RUFF) check natsaga tests examples
	$(MYPY) --strict natsaga
	$(PYRIGHT) --pythonpath $(PYTHON)

test: ## Run the full test suite (requires docker for integration tests)
	$(PYTEST) -v

test-unit: ## Run only unit tests (no Docker required)
	$(PYTEST) tests/ -v -m "not integration"

test-integration: ## Run only integration tests
	$(PYTEST) tests/ -v -m integration

EXAMPLE_COMPOSE := docker compose -f examples/order_saga/docker-compose.yml

example-up: ## Start Postgres + NATS for the order saga example
	$(EXAMPLE_COMPOSE) up -d --wait

example-down: ## Stop the example infrastructure and delete its data
	$(EXAMPLE_COMPOSE) down -v

bench: example-up ## Run the end-to-end example benchmark (COUNT=1000 by default)
	$(PYTHON) -m examples.order_saga.bench --count $(or $(COUNT),1000)

clean: ## Remove python cache files and virtual environment
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	find . -type d -name ".ruff_cache" -exec rm -rf {} +
	find . -type d -name ".mypy_cache" -exec rm -rf {} +
	rm -rf .venv
	@echo "Cleaned up cache directories and virtual environment."
