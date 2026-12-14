.PHONY: install test lint run db-up load sample

install:
	pip install -e ".[dev]"

test:
	pytest

lint:
	ruff check src tests

sample:        ## generate a synthetic Olist-shaped dataset (no Kaggle needed)
	python scripts/generate_sample_data.py --out data/raw --orders 5000

run:
	python -m olist_pipeline.run --stage all

db-up:
	docker compose up -d

load:
	python -m olist_pipeline.run --stage load
