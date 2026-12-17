.DEFAULT_GOAL := help
.PHONY: help install hooks test bench test-integration lint sprint services-up services-down build check clean release docs-dev docs-build

VERSION := $(shell sed -n 's/^version = "\(.*\)"/\1/p' pyproject.toml)
COMPOSE := docker compose -f compose.test.yml

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

install: ## Create .venv and install the package with all extras and dev dependencies
	uv sync --all-extras

hooks: ## Install the git pre-commit hooks
	uv run pre-commit install

test: ## Run the unit test suite (integration tests are deselected)
	uv run pytest

bench: ## Run the regression benchmarks locally (pytest-codspeed)
	uv run --group bench pytest benchmarks/test_regression.py

test-integration: ## Run integration tests (needs `make services-up` and SNOWFLAKEKIT_TEST_* URLs)
	uv run pytest -m integration

lint: ## ruff check, ruff format --check, mypy --strict
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

sprint: ## Sprint verify: make sprint T="<test paths>" F="<owned source paths>"
	@test -n "$(strip $(T))" || (echo 'usage: make sprint T="<test paths>" F="<source paths>"'; exit 2)
	uv run pytest $(T)
	uv run ruff check $(F) $(T)
	uv run ruff format --check $(F) $(T)
	uv run mypy --strict $(or $(strip $(F)),$(T))

services-up: ## Start redis, postgres, mysql, zookeeper and etcd for integration tests
	$(COMPOSE) up -d --wait

services-down: ## Stop the integration test services
	$(COMPOSE) down -v

build: clean ## Build sdist and wheel into dist/
	uv build

check: build ## Validate the built distributions
	uvx twine check dist/*

clean: ## Remove build artifacts and caches
	rm -rf dist build *.egg-info .pytest_cache .mypy_cache .ruff_cache .coverage
	find . -type d -name __pycache__ -prune -exec rm -rf {} +

release: ## Run tests, then tag and push v<version> (no upload; the tag triggers the Trusted Publishing workflow)
	@git diff --quiet && git diff --cached --quiet || (echo "Working tree not clean"; exit 1)
	@git rev-parse "v$(VERSION)" >/dev/null 2>&1 && (echo "Tag v$(VERSION) already exists"; exit 1) || true
	@git ls-remote --exit-code --tags origin "refs/tags/v$(VERSION)" >/dev/null 2>&1 && (echo "Tag v$(VERSION) already exists on origin"; exit 1) || true
	$(MAKE) test
	git tag -a "v$(VERSION)" -m "v$(VERSION)"
	git push origin "v$(VERSION)"

docs-dev: ## Run the documentation site dev server (website/)
	cd website && npm run dev

docs-build: ## Build the documentation site (website/)
	cd website && npm ci && npm run build
