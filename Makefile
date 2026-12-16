.DEFAULT_GOAL := help
.PHONY: help install test build check clean publish-test publish release

VERSION := $(shell sed -n 's/^version = "\(.*\)"/\1/p' pyproject.toml)

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

install: ## Create .venv and install the package with dev dependencies
	uv sync

test: ## Run the test suite
	uv run pytest

build: clean ## Build sdist and wheel into dist/
	uv build

check: build ## Validate the built distributions
	uvx twine check dist/*

clean: ## Remove build artifacts and caches
	rm -rf dist build *.egg-info .pytest_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +

publish-test: check ## Upload to TestPyPI
	uv publish --publish-url https://test.pypi.org/legacy/

publish: check ## Upload to PyPI
	uv publish

release: ## Run tests, publish to PyPI, then tag and push the version from pyproject.toml
	@git diff --quiet && git diff --cached --quiet || (echo "Working tree not clean"; exit 1)
	@git rev-parse "v$(VERSION)" >/dev/null 2>&1 && (echo "Tag v$(VERSION) already exists"; exit 1) || true
	$(MAKE) test
	$(MAKE) publish
	git tag -a "v$(VERSION)" -m "v$(VERSION)"
	git push origin "v$(VERSION)"
