.PHONY: install test run seed docker sam-validate sam-deploy

install:
	pip install -r requirements-dev.txt

test:
	pytest -q

run:
	uvicorn app.main:app --reload --port 8000

seed:
	python scripts/run_local.py

docker:
	docker compose up --build

sam-validate:
	sam validate --lint

sam-deploy:
	sam build && sam deploy --guided
