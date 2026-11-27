.PHONY: install test up down local e2e samples sim transform api
install:   ## install runtime + dev deps
	pip install -r requirements-dev.txt
test:      ## unit + contract tests (no Kafka needed)
	python -m pytest -q
up:        ## full stack in Docker: Kafka + topics + transform + API + simulator
	docker compose up --build
down:
	docker compose down -v
local:     ## run all three services locally against KAFKA_BOOTSTRAP_SERVERS
	./scripts/run_local.sh
e2e:       ## live end-to-end check (transform must be running)
	python scripts/e2e_check.py
samples:   ## capture real pipeline output into samples/
	python scripts/capture_samples.py 200
sim:
	python fleet_simulator.py
transform:
	python transform.py
api:
	python alerts_api.py
