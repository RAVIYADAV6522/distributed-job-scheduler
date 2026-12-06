.PHONY: up down test logs kill-worker
up:
	docker compose up --build -d
down:
	docker compose down
test:
	docker compose run --rm --build tests
logs:
	docker compose logs -f api worker
kill-worker:
	docker kill --signal SIGKILL jobsched-worker-$${N:-2}
