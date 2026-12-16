.PHONY: up down logs test load-test clean

up:
	docker compose up --build

up-d:
	docker compose up --build -d

down:
	docker compose down

clean:
	docker compose down -v

logs:
	docker compose logs -f

test:
	cd services/ingestion-api && go test -v -race ./...
	cd services/log-consumer && pytest -v

load-test:
	python3 scripts/load_test.py --rate 100 --duration 45
