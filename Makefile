.PHONY: up build upbuild down seed logs

up:
	docker-compose up -d

build:
	docker-compose build

upbuild:
	docker-compose up --build -d

down:
	docker-compose down

seed:
	python3 generate_samples.py

logs:
	docker-compose logs -f
