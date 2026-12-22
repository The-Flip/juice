.PHONY: help test test-js perf e2e check lint format typecheck quality precommit serve backup archive pull-prod deploy-tap deploy-air

# scripts/deploy-tap.sh: HOST is a deploy/tap/<HOST>.toml, ACTION one of
# install|restart|stop|status|logs|pull (DAYS=... for pull).
HOST ?= bumper
ACTION ?= install

help:
	@echo "juice Makefile commands:"
	@echo ""
	@echo "  make test       - Run the Python test suite"
	@echo "  make test-js    - Run the JS unit tests (node --test)"
	@echo "  make perf       - Time real work on a big generated database (ROWS=60000000; 400000000 is production's size)"
	@echo "  make e2e        - Run the Playwright e2e suite (cloud-free, seeded fixture)"
	@echo "  make check      - Run both Python and JS tests"
	@echo "  make lint       - Run ruff linter (auto-fix)"
	@echo "  make format     - Run ruff formatter"
	@echo "  make typecheck  - Run mypy type checking"
	@echo "  make quality    - Format, lint, and typecheck"
	@echo "  make precommit  - Run pre-commit hooks"
	@echo "  make serve      - Start the juice server"
	@echo "  make backup     - Pull a prod DB backup to data/backups/ (DAYS=N: last N days of readings)"
	@echo "  make archive    - Add new prod readings to the monthly files in data/archive/ (DAYS=N or FROM=backup)"
	@echo "  make pull-prod  - Refresh the local dev DB from production"
	@echo "  make deploy-tap - Install/update tap on a museum box (HOST=bumper ACTION=install)"
	@echo "  make deploy-air - Install/update airtap on a museum box (HOST=bumper ACTION=install)"
	@echo ""

test:
	uv run pytest

ROWS ?= 60000000
perf:
	PERF_ROWS=$(ROWS) uv run pytest tests/perf -m perf

node_modules: package-lock.json
	npm ci
	@touch node_modules

test-js: node_modules
	node --test 'juice/web/**/*.test.js'

e2e: node_modules
	npx playwright install --with-deps chromium
	npm run e2e

check: test test-js

lint:
	uv run ruff check . --fix

format:
	uv run ruff format .

typecheck:
	uv run mypy juice tap airtap

quality: format lint typecheck
	@echo "All quality checks passed!"

precommit:
	uv run pre-commit run --all-files

serve:
	uv run juice serve

backup:
	./scripts/backup-prod.sh $(DAYS)

archive:
	uv run python scripts/archive-readings.py $(if $(FROM),--from "$(FROM)") $(if $(DAYS),--days $(DAYS))

pull-prod:
	./scripts/sync-prod-to-dev.sh

deploy-tap:
	./scripts/deploy-tap.sh $(HOST) $(ACTION) $(DAYS)

deploy-air:
	./scripts/deploy-air.sh $(HOST) $(ACTION) $(DAYS)
