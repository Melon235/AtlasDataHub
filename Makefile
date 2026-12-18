export PATH := $(HOME)/.local/bin:$(HOME)/.cargo/bin:$(PATH)

UV ?= uv
UV_RUN_OFFLINE := UV_OFFLINE=1 $(UV) run --frozen --offline
ATLAS_ENV_FILE ?= deploy/.env
COMPOSE_FILE := deploy/docker-compose.yml

.PHONY: benchmark test-integration workbench setup format format-check lint typecheck architecture-check test verify \
	infra-up-core infra-up-rag infra-up-orchestrator infra-up-full infra-down migrate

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

infra-down:
	docker compose --env-file "$(ATLAS_ENV_FILE)" -f "$(COMPOSE_FILE)" --profile full down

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

.PHONY: test-backend test-disposable
test-backend:
	$(UV_RUN_OFFLINE) pytest -q tests/stage7 tests/stage8 tests/stage9 tests/stage10 tests/stage11 tests/stage12

test-disposable:
	$(UV_RUN_OFFLINE) python -m scripts.run_disposable_integration
