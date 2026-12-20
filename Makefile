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
	$(UV_RUN_OFFLINE) pytest -q tests/stage7 tests/stage8 tests/stage9 tests/stage10 tests/stage11 tests/stage12 tests/stage13 tests/stage14 tests/stage15 tests/stage16 tests/stage17 tests/stage18 tests/stage19

test-disposable:
	$(UV_RUN_OFFLINE) python -m scripts.run_disposable_integration

.PHONY: check-monitoring
check-monitoring:
	$(UV_RUN_OFFLINE) python -m scripts.check_monitoring

.PHONY: smoke-monitoring
smoke-monitoring: check-monitoring
	$(UV_RUN_OFFLINE) pytest -q -m integration tests/stage16/prometheus_smoke.py

.PHONY: benchmark-lanes
benchmark-lanes:
	ATLAS_TEST_LANE_NOTICES=1000 ATLAS_TEST_LANE_ROUNDS=3 \
	PYTEST_ADDOPTS='-k worker_lane_backlog' $(MAKE) test-disposable

.PHONY: benchmark-rates benchmark-rates-once
benchmark-rates:
	@set -e; for rotation in 0 1 2; do \
		ATLAS_TEST_CAPACITY_ROTATE=$$rotation $(MAKE) benchmark-rates-once; \
	done

benchmark-rates-once:
	ATLAS_TEST_CAPACITY_ORDERS=1000000 ATLAS_TEST_CAPACITY_ASSETS=200 \
	ATLAS_TEST_CAPACITY_MATRIX=15 ATLAS_TEST_CAPACITY_RAMP=1 \
	PYTEST_ADDOPTS='-k capacity_and_worker_recovery' $(MAKE) test-disposable

.PHONY: benchmark-accounts
benchmark-accounts:
	ATLAS_TEST_CAPACITY_ORDERS=1000000 ATLAS_TEST_CAPACITY_ASSETS=200 \
	ATLAS_TEST_CAPACITY_POPULATION=100 ATLAS_TEST_CAPACITY_SECONDS=20 ATLAS_TEST_CAPACITY_RATE=25 \
	PYTEST_ADDOPTS='-k capacity_and_worker_recovery' $(MAKE) test-disposable

.PHONY: benchmark-capacity
benchmark-capacity:
	ATLAS_TEST_CAPACITY_ORDERS=1000000 ATLAS_TEST_CAPACITY_ASSETS=200 \
	ATLAS_TEST_CAPACITY_SECONDS=900 ATLAS_TEST_CAPACITY_MATRIX=30 \
	ATLAS_TEST_CAPACITY_RATE=15 ATLAS_TEST_CAPACITY_RECIPIENTS=1000 \
	PYTEST_ADDOPTS='-k capacity_and_worker_recovery' $(MAKE) test-disposable

.PHONY: benchmark-quarter benchmark-quarter-legacy benchmark-verifier
PERIOD_ORDERS ?= 1000000
benchmark-quarter:
	ATLAS_TEST_PERIOD_ORDERS=$(PERIOD_ORDERS) PYTEST_ADDOPTS='-k quarter_delivery -s' $(MAKE) test-disposable

benchmark-verifier:
	ATLAS_TEST_COMPARE_VERIFIER=1 $(MAKE) benchmark-quarter PERIOD_ORDERS=1003

benchmark-quarter-legacy:
	ATLAS_TEST_PERIOD_ORDERS=$(PERIOD_ORDERS) $(UV_RUN_OFFLINE) python -m scripts.run_settlement_baseline

.PHONY: finance-journey benchmark-journey
JOURNEY_ORDERS ?= 10003
JOURNEY_ROUNDS ?= 3
finance-journey:
	$(UV_RUN_OFFLINE) python -m scripts.run_finance_journey --orders "$(JOURNEY_ORDERS)"

benchmark-journey:
	$(UV_RUN_OFFLINE) python -m scripts.run_finance_journey --orders "$(JOURNEY_ORDERS)" \
		--compare --rounds "$(JOURNEY_ROUNDS)"

.PHONY: benchmark-quarter-rotations
ROTATION_ORDERS ?= 10003
benchmark-quarter-rotations:
	$(UV_RUN_OFFLINE) python -m scripts.compare_quarters --orders "$(ROTATION_ORDERS)"

.PHONY: benchmark-order-plans
benchmark-order-plans:
	@set -e; for stats in fresh analyzed; do \
		ATLAS_TEST_PLAN_ORDERS=10800 ATLAS_TEST_PLAN_STATS=$$stats \
		PYTEST_ADDOPTS='-k position_update_plan -s' $(MAKE) test-disposable; \
	done

.PHONY: test-recovery benchmark-mixed benchmark-settlement
test-recovery:
	$(UV_RUN_OFFLINE) python -m scripts.run_disposable_integration --recovery

MIXED_ORDERS ?= 20000
MIXED_SENDERS ?= 6
MIXED_SECONDS ?= 30
MIXED_RATE ?= 15
benchmark-mixed:
	ATLAS_TEST_PERIOD_ORDERS=$(MIXED_ORDERS) ATLAS_TEST_SENDERS=$(MIXED_SENDERS) \
	ATLAS_TEST_MIXED_SECONDS=$(MIXED_SECONDS) ATLAS_TEST_MIXED_RATE=$(MIXED_RATE) \
	PYTEST_ADDOPTS='-k mixed_settlement -s' $(MAKE) test-disposable

benchmark-settlement:
	$(UV_RUN_OFFLINE) python -m scripts.compare_settlement --plans --orders $(MIXED_ORDERS) \
		--senders $(MIXED_SENDERS) --seconds $(MIXED_SECONDS) --rate $(MIXED_RATE)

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
