.PHONY: setup up down ingest

setup:
	poetry install

up:
	docker compose up -d

down:
	docker compose down

ingest:
	poetry run python -m src.vectorforge.ingestion.run_ingestion

process:
	poetry run python -m src.vectorforge.processing.spark_jobs.batch_embed

api:
	poetry run uvicorn src.vectorforge.api.search:app --reload

ui:
	poetry run streamlit run src/vectorforge/dashboard/app.py
