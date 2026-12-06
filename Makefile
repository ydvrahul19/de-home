.PHONY: test up down logs demo-local
test:            ## run unit + end-to-end + failure-injection tests (no Docker needed)
	cd pipeline && pip install -q -r requirements-dev.txt && python -m pytest -q
up:              ## start LocalStack + producer + pipeline
	docker-compose up --build
down:
	docker-compose down -v
logs:
	docker-compose logs -f pipeline

demo-local:      ## no Docker needed: mock AWS + real producer generator + pipeline + reader
	cd pipeline && pip install -q -r requirements-dev.txt && python scripts/demo_local.py
