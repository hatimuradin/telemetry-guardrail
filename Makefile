.PHONY: up down seed logs

up:
	docker-compose up --build -d

down:
	docker-compose down

seed: # seed DB tables and optionally seed services
	# wait for postgres to be ready, then run SQL scripts
	./scripts/wait-for-it.sh postgres:5435 -- bash -c "psql $${PG_DSN} -f /seed/seed_services.sql"

logs:
	docker-compose logs -f
