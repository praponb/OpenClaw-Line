SHELL := /bin/bash
COMPOSE := docker compose --env-file demo/.env -f demo/docker-compose.yml
# The demo Airflow container is in compose profile "demo". COMPOSE_PROFILES comes
# from demo/.env when the line is there (empty = another Airflow via
# AIRFLOW_BASE_URL, no demo container), otherwise "demo".
COMPOSE_PROFILES ?= $(shell grep -q '^COMPOSE_PROFILES=' demo/.env 2>/dev/null && sed -n 's/^COMPOSE_PROFILES=//p' demo/.env | tail -1 || echo demo)
export COMPOSE_PROFILES
STATE := demo/.state

.PHONY: daily-summary airflow-db-clean install build typecheck test test-py validate-plugin stage-plugin seed demo-env demo-prepare demo-up demo-dry demo-trigger demo-logs demo-down demo-tunnel feedback-report eval-live demo-dashboard build-docker demo-prepare-docker state demo-clean lakehouse-validate lakehouse-deploy lakehouse-run

install:
	npm install

build:
	npm run build

typecheck:
	npm run typecheck

test:
	npm test

test-py:
	python3 -m pytest -q airflow/tests databricks/tests

# Regenerates/validates openclaw.plugin.json against the defineToolPlugin entry.
validate-plugin: build
	cd packages/plugin && npx openclaw plugins build --entry ./dist/index.js --check && npx openclaw plugins validate --entry ./dist/index.js

stage-plugin: build
	node scripts/stage-plugin.mjs $(STATE)/plugin/pipeline-investigator packages/plugin
	node scripts/stage-plugin.mjs $(STATE)/plugin/report-capture packages/report-capture

seed:
	python3 demo/seed_repo.py $(STATE)/repo

demo-env:
	@test -f demo/.env || (cp demo/.env.example demo/.env && echo "Created demo/.env - fill in GOOGLE_CLOUD_PROJECT, the Vertex key in demo/.state/vertex/ (and LINE_* for delivery), then re-run." && exit 1)

# Airflow simple-auth-manager passwords: admin, read-only investigator (viewer) and,
# when AIRFLOW_TRIGGER_PASSWORD is set, the dashboard's "Run pipeline" account (user).
demo-prepare: demo-env stage-plugin seed state

# Same as demo-prepare, but builds with Node inside Docker (servers without Node 24).
demo-prepare-docker: demo-env build-docker seed state

NODE_IMAGE ?= node:24
build-docker:
	docker run --rm -u "$$(id -u):$$(id -g)" -e HOME=/tmp -e npm_config_cache=/tmp/.npm \
	  -v "$(CURDIR)":/w -w /w $(NODE_IMAGE) sh -c 'npm ci --no-audit --no-fund && npm run build && \
	  node scripts/stage-plugin.mjs $(STATE)/plugin/pipeline-investigator packages/plugin && \
	  node scripts/stage-plugin.mjs $(STATE)/plugin/report-capture packages/report-capture'

state:
	@mkdir -p $(STATE)/incidents $(STATE)/airflow-auth $(STATE)/feedback
	@set -a; source demo/.env; set +a; umask 077; \
	  if [ -n "$$AIRFLOW_TRIGGER_PASSWORD" ]; then \
	    printf '{"admin": "%s", "investigator": "%s", "dashboard": "%s"}\n' "$$AIRFLOW_ADMIN_PASSWORD" "$$AIRFLOW_VIEWER_PASSWORD" "$$AIRFLOW_TRIGGER_PASSWORD"; \
	  else \
	    printf '{"admin": "%s", "investigator": "%s"}\n' "$$AIRFLOW_ADMIN_PASSWORD" "$$AIRFLOW_VIEWER_PASSWORD"; \
	  fi > $(STATE)/airflow-auth/passwords.json

demo-up: demo-prepare
	$(COMPOSE) up -d --build
	@echo "Airflow UI: http://localhost:8080 (admin / AIRFLOW_ADMIN_PASSWORD)"

# Dry run: worker writes the incident instead of calling /hooks/agent; the
# report is printed here instead of being sent to LINE.
demo-dry: demo-prepare
	DRY_RUN=1 $(COMPOSE) up -d --build
	$(MAKE) demo-trigger
	cd demo && COMPOSE_FILE=docker-compose.yml COMPOSE_ENV_FILES=.env ./run_dry.sh

demo-trigger:
	@touch $(STATE)/.trigger-marker
	@echo "Waiting for Airflow to be healthy..."
	@until [ "$$($(COMPOSE) ps --format '{{.Health}}' airflow)" = "healthy" ]; do sleep 5; done
	@until $(COMPOSE) exec -T airflow airflow dags list 2>/dev/null | grep -q daily_revenue_pipeline; do sleep 5; done
	$(COMPOSE) exec -T airflow airflow dags unpause daily_revenue_pipeline
	$(COMPOSE) exec -T airflow airflow dags trigger daily_revenue_pipeline
	@echo "Triggered. The worker dispatches after DEDUPE_WINDOW_S. Follow with: make demo-logs"

demo-logs:
	$(COMPOSE) logs -f ingestion-worker openclaw-gateway

# Phase 3: start a Cloudflare tunnel to the worker's LINE webhook listener and
# register https://<tunnel>/line/webhook as the LINE channel's webhook URL.
demo-tunnel:
	cd demo && ./tunnel.sh

# Live dashboard (internal worker port, localhost only).
demo-dashboard:
	@set -a; source demo/.env; set +a; url="http://localhost:$${WORKER_HOST_PORT:-8090}/dashboard"; \
	  echo "Dashboard: $$url"; command -v open >/dev/null && open "$$url" || true

# Feedback review for prompt tuning: make feedback-report [DAYS=30]
feedback-report:
	$(COMPOSE) exec -T ingestion-worker node dist/report.js --days $(or $(DAYS),30)

# Short summary of the last DAYS (default 1) to LINE: make daily-summary [DAYS=1]. Server crontab:
#   0 8 * * * PATH=/usr/local/bin:/usr/bin:/bin; cd $HOME/OpenClaw-Line && make -s daily-summary > demo/.state/daily-summary.log 2>&1
daily-summary:
	$(COMPOSE) exec -T ingestion-worker node dist/report.js --days $(or $(DAYS),1) --summary --line

# Live investigator tests (test DAGs finance_nightly_jobs / investigator_cascade):
# each scenario is a real investigation (model cost + 2 LINE pushes). Run on the Docker host.
# make eval-live, or make eval-live SCENARIOS="prompt_injection cascade"
# When demo/.env points the investigator at another Airflow (AIRFLOW_BASE_URL), the
# worker and gateway read the demo Airflow for the run and are restored afterwards.
eval-live:
	@if grep -q '^AIRFLOW_BASE_URL=' demo/.env && ! grep -q '^AIRFLOW_BASE_URL=http://airflow:8080$$' demo/.env; then \
	  demo/with_demo_airflow.sh python3 demo/eval_live.py $(SCENARIOS); \
	else \
	  python3 demo/eval_live.py $(SCENARIOS); \
	fi

# Stops and removes containers; keeps Airflow history (airflow-home volume) and demo/.state.
demo-down:
	$(COMPOSE) --profile tunnel --profile tunnel-quick down

# Also deletes Airflow history (the airflow-home volume).
demo-clean:
	$(COMPOSE) --profile tunnel --profile tunnel-quick down -v

# Databricks on GCP pipeline (databricks/). Log in once with:
#   databricks auth login --host <workspace URL> --profile $(LAKEHOUSE_PROFILE)
LAKEHOUSE_PROFILE ?= openclaw
FAULT ?= none
lakehouse-validate:
	cd databricks && databricks bundle validate -p $(LAKEHOUSE_PROFILE)

lakehouse-deploy:
	cd databricks && databricks bundle deploy -p $(LAKEHOUSE_PROFILE)

# Manual run; FAULT=schema_drift|null_amounts|empty simulates upstream breakage.
lakehouse-run:
	cd databricks && databricks bundle run daily_revenue_lakehouse -p $(LAKEHOUSE_PROFILE) --params inject_fault=$(FAULT)

# Retention for Airflow's metadata DB (DAG runs, task instances, XComs). Runs outside
# the task sandbox: Airflow 3 tasks can't reach the metadata DB. Server crontab (docker is
# in /usr/local/bin, which cron's default PATH lacks):
#   15 3 * * * PATH=/usr/local/bin:/usr/bin:/bin; cd $HOME/OpenClaw-Line && make -s airflow-db-clean > demo/.state/airflow-db-clean.log 2>&1
AIRFLOW_METADATA_RETENTION_DAYS ?= 90
airflow-db-clean:
	$(COMPOSE) exec -T airflow airflow db clean \
	  --clean-before-timestamp "$$(date -u -d '-$(AIRFLOW_METADATA_RETENTION_DAYS) days' +%Y-%m-%dT%H:%M:%S+00:00)" --skip-archive --yes

# Production Airflow (airflow/production/docker-compose.yml): DAGs from the read-only
# clone PROD_DAGS_REPO (default ~/prod-dags). The demo stack must be up (shared network).
PROD_AIRFLOW := docker compose --env-file demo/.env -f airflow/production/docker-compose.yml
.PHONY: prod-airflow-state prod-airflow-up prod-airflow-db-clean
prod-airflow-state:
	@mkdir -p $(STATE)/prod-airflow-auth
	@set -a; source demo/.env; set +a; umask 077; \
	  if [ -n "$$AIRFLOW_TRIGGER_PASSWORD" ]; then \
	    printf '{"admin": "%s", "investigator": "%s", "dashboard": "%s"}\n' "$$PROD_AIRFLOW_ADMIN_PASSWORD" "$$AIRFLOW_VIEWER_PASSWORD" "$$AIRFLOW_TRIGGER_PASSWORD"; \
	  else \
	    printf '{"admin": "%s", "investigator": "%s"}\n' "$$PROD_AIRFLOW_ADMIN_PASSWORD" "$$AIRFLOW_VIEWER_PASSWORD"; \
	  fi > $(STATE)/prod-airflow-auth/passwords.json

prod-airflow-up: prod-airflow-state
	$(PROD_AIRFLOW) up -d --build

# Server crontab: 25 3 * * * PATH=/usr/local/bin:/usr/bin:/bin; cd $HOME/OpenClaw-Line && make -s prod-airflow-db-clean > demo/.state/prod-airflow-db-clean.log 2>&1
prod-airflow-db-clean:
	$(PROD_AIRFLOW) exec -T scheduler airflow db clean \
	  --clean-before-timestamp "$$(date -u -d '-$(AIRFLOW_METADATA_RETENTION_DAYS) days' +%Y-%m-%dT%H:%M:%S+00:00)" --skip-archive --yes

