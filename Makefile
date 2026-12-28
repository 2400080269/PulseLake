.PHONY: up spark-up topics health logs down reset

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
