.PHONY: up down test test-unit test-int lint typecheck migrate demo

up:
	docker compose up --build -d

down:
	docker compose down -v

test:
	pytest -q --cov=app --cov-report=term-missing --cov-fail-under=85

test-unit:
	pytest tests/unit

test-int:
	docker compose up -d postgres redis
	pytest tests/integration

lint:
	ruff check app tests
	ruff format --check app tests

typecheck:
	mypy app

migrate:
	docker compose run --rm migrate

demo:
	bash scripts/demo.sh
