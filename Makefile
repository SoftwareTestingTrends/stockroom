# One command per job. Every target exits non-zero on failure.
.PHONY: install up down reset seed run status test test-integration lint format

install:  ## install Python and the dependencies
	uv sync

up:  ## start Postgres (primary and replica), Redpanda and Toxiproxy in Docker
	docker compose up -d --wait

down:  ## stop the Docker services (data is kept)
	docker compose down

reset:  ## stop the Docker services and delete their data
	docker compose down -v
	rm -f var/*.db

seed:  ## load the seed data and start a fresh flash sale
	uv run stockroom seed

run:  ## run the store, the payment service and the worker (Ctrl-C stops them)
	uv run stockroom run

status:  ## show settings, what's running and how far the replica is behind
	uv run stockroom status

test:  ## unit tests (no Docker needed)
	uv run pytest

test-integration:  ## tests that reproduce the course's bugs (needs `make up`)
	uv run pytest -m integration

lint:  ## style and correctness checks (no changes made)
	uv run ruff check .
	uv run ruff format --check .

format:  ## auto-fix formatting
	uv run ruff check --fix .
	uv run ruff format .
