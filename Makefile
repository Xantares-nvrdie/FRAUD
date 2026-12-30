.DEFAULT_GOAL := help
UV := $(shell command -v uv 2>/dev/null || echo .tools/uv/bin/uv)
PY := .venv/bin/python
OPS := $(PY) -m fraud_detection.ops
COMPOSE := docker compose
LOCAL := $(COMPOSE) --profile local

.PHONY: help setup init provision-neon up up-local topics local neon migrate health benchmark test integration persistence status logs down restart lint format typecheck check verify

help:
	@echo "make setup | local | neon | up | down | status | logs | restart"
	@echo "make migrate | health | benchmark | test | integration | persistence | check | verify"

setup:
	@test -x "$(UV)" || python3.11 -m pip install --disable-pip-version-check --target .tools/uv "uv>=0.8,<1"
	$(UV) sync --python 3.11 --group spark $(if $(wildcard uv.lock),--locked,)
	@test -e .env || (umask 077 && cp .env.example .env)

init:
	@test -e .git || git init -b main

# Explicitly opt in to creating a new project. Never invoked by setup or verify.
provision-neon:
	neon projects create --name fraud-detection --region-id aws-ap-southeast-1 --pg-version 17 --no-secrets

up:
	$(COMPOSE) up -d --wait --wait-timeout 180 kafka
	$(MAKE) topics

up-local:
	$(LOCAL) up -d --wait --wait-timeout 180 kafka postgres
	$(MAKE) topics

topics:
	$(COMPOSE) run --rm --no-deps kafka-init

local: up-local
	$(OPS) migrate --local
	$(OPS) health --local

neon: up
	$(OPS) migrate --neon
	$(OPS) health --neon

migrate:
	$(OPS) migrate $(if $(filter neon,$(MODE)),--neon,)

health:
	$(OPS) health

benchmark:
	$(OPS) benchmark
	$(LOCAL) stats --no-stream

test:
	$(PY) -m pytest -q tests/unit

integration: up-local
	$(OPS) integration --local

persistence: up-local
	$(OPS) migrate --local
	$(OPS) restart-test --local

status:
	$(LOCAL) ps

logs:
	$(LOCAL) logs --tail 100

down:
	$(LOCAL) down

restart:
	$(LOCAL) restart

lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

format:
	.venv/bin/ruff format .

typecheck:
	$(PY) -m mypy

check: lint typecheck test
	$(LOCAL) --profile tools config --quiet

verify: setup
	$(MAKE) check
	$(MAKE) up-local
	$(OPS) migrate --local
	$(OPS) integration --local
	$(OPS) restart-test --local
