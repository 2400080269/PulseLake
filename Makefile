.PHONY: up spark-up topics health logs down reset producer api dashboard benchmark test lint

up:
	docker compose up -d

spark-up:
	docker compose --profile spark up -d

topics:
	docker exec pulselake-redpanda rpk topic create ecommerce_events -p 3 -r 1 || true
	docker exec pulselake-redpanda rpk topic list

health:
	docker compose --profile spark ps
	docker exec pulselake-redpanda rpk cluster health
	docker exec pulselake-redpanda rpk topic list

logs:
	docker compose logs -f --tail=100

down:
	docker compose --profile spark down

reset:
	docker compose --profile spark down -v

producer:
	python -m producer.event_generator

api:
	uvicorn api.main:app --host 0.0.0.0 --port 8000 --reload

dashboard:
	streamlit run dashboard/app.py --server.port 8501

benchmark:
	python scripts/benchmark.py

test:
	pytest

lint:
	ruff check .
