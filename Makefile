export PATH := $(HOME)/.local/bin:$(HOME)/.cargo/bin:$(PATH)

UV ?= uv
UV_RUN_OFFLINE := UV_OFFLINE=1 $(UV) run --frozen --offline
ATLAS_ENV_FILE ?= deploy/.env
COMPOSE_FILE := deploy/docker-compose.yml

.PHONY: benchmark test-integration workbench setup format format-check lint typecheck architecture-check test verify \
	infra-up-core infra-up-rag infra-up-orchestrator infra-up-full infra-up-exports infra-down migrate

setup:
	$(UV) sync

format:
	$(UV_RUN_OFFLINE) ruff format services migrations scripts tests benchmarks

format-check:
	$(UV_RUN_OFFLINE) ruff format --check services migrations scripts tests benchmarks

lint:
	$(UV_RUN_OFFLINE) ruff check services migrations scripts tests benchmarks

typecheck:
	$(UV_RUN_OFFLINE) mypy services migrations scripts tests benchmarks

architecture-check:
	$(UV_RUN_OFFLINE) python scripts/check_import_boundaries.py
	$(UV_RUN_OFFLINE) python scripts/check_forbidden_tracked_files.py

test:
	$(UV_RUN_OFFLINE) pytest

verify:
	$(MAKE) format-check
	$(MAKE) lint
	$(MAKE) typecheck
	$(MAKE) architecture-check
	$(MAKE) test

infra-up-core:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile core up -d

infra-up-rag:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile rag up -d

infra-up-orchestrator:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile orchestrator up -d

infra-up-full:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile full up -d

infra-up-exports:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile worker --profile exports up -d

infra-down:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile full --profile exports down

migrate:
	$(UV) run --env-file "$(ATLAS_ENV_FILE)" --frozen alembic upgrade head

workbench:
	$(UV_RUN_OFFLINE) python scripts/run_workbench.py --owner-pid "$$PPID"

benchmark:
	$(UV_RUN_OFFLINE) python -m benchmarks.run_all

test-integration:
	$(UV_RUN_OFFLINE) pytest -m integration -v tests/integration

.PHONY: export-corpus
export-corpus:
	@test -n "$(OUTPUT_DIR)" || { echo "Specify OUTPUT_DIR"; exit 2; }
	$(UV_RUN_OFFLINE) python -m scripts.export_enterprise_corpus --output-dir "$(OUTPUT_DIR)"

.PHONY: test-backend test-disposable benchmark-exports
test-backend:
	$(UV_RUN_OFFLINE) pytest -q tests/stage7 tests/stage8 tests/stage9 tests/stage10 tests/stage11 tests/stage12 tests/stage13 tests/stage14 tests/stage15

test-disposable:
	$(UV_RUN_OFFLINE) python -m scripts.run_disposable_integration

.PHONY: benchmark-finance
benchmark-finance:
	ATLAS_TEST_FINANCE_ROWS=1000000 PYTEST_ADDOPTS='-k settlement_close_race' $(MAKE) test-disposable

.PHONY: benchmark-reports
benchmark-reports:
	ATLAS_TEST_REPORT_CATALOG=100 ATLAS_TEST_REPORT_ORDERS=100003 \
	ATLAS_TEST_REPORT_MEMBERS=1000 ATLAS_TEST_REPORT_FULL=1 \
	PYTEST_ADDOPTS='-k "reporting_scale or monthly_mixed_load"' $(MAKE) test-disposable

# Rotate the three variants. Every run creates new disposable databases.
benchmark-exports:
	@set -e; for variant in single batch outer outer single batch batch outer single; do \
		ATLAS_TEST_EXPORT_VARIANT=$$variant ATLAS_TEST_EXPORT_ROWS=100003 \
		PYTEST_ADDOPTS='-k report_export_concurrent_submission_and_restart' \
		$(MAKE) test-disposable; \
	done
