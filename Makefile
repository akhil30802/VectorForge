.PHONY: setup up down ingest

setup:
	poetry install

up:
	docker compose up -d

down:
	docker compose down

ingest:
	poetry run python -m src.vectorforge.ingestion.run_ingestion
