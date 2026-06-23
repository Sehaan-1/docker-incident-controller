.PHONY: api once worker raft proto test unit raft-test integration lint compose-up compose-down \
	demo phase-d-demo health break-nginx break-app chaos-run chaos-report chaos-test chaos-docker \
	chaos-reset chaos-netem chaos-partition

api:
	uvicorn agent.api.main:app --reload --host 0.0.0.0 --port 8000

once:
	python -m agent.core.worker --once

worker:
	python -m agent.core.worker --loop

# Raft-replicated worker: needs RAFT_NODE_ID + RAFT_PEERS (see README).
raft:
	python -m agent.core.worker --raft

# Regenerate agent/raft/raft_pb2*.py from proto/raft.proto.
proto:
	python -m grpc_tools.protoc -Iproto --python_out=agent/raft --grpc_python_out=agent/raft proto/raft.proto
	python -c "import pathlib; p = pathlib.Path('agent/raft/raft_pb2_grpc.py'); p.write_text(p.read_text().replace('import raft_pb2 as raft__pb2', 'from agent.raft import raft_pb2 as raft__pb2'))"

test unit:
	pytest tests/unit

raft-test:
	pytest tests/unit/test_raft_protocol.py tests/unit/test_raft_cluster.py tests/unit/test_raft_fencing.py tests/unit/test_raft_leader_gate.py tests/unit/test_raft_grpc.py tests/unit/test_raft_runtime.py tests/unit/test_raft_pipeline_e2e.py tests/unit/test_raft_durability.py -v

integration:
	pytest tests/integration

# --- Chaos harness -----------------------------------------------------------
# Full in-process chaos suite (5 replicas, partitions, loss, kills, benchmark).
# Writes docs/chaos-report.md and docs/chaos-measurements.json.
chaos-run chaos-report:
	python chaos/run_suite.py --mode in-process --fail-on-invariant \
		--report docs/chaos-report.md --json docs/chaos-measurements.json

# Fast gate: harness unit tests + baseline/partition/loss/kill scenarios.
# CHAOS_FULL=1 adds the inverted split, both loss profiles and the heal loop.
chaos-test:
	pytest tests/unit/test_chaos_harness.py tests/unit/test_chaos_scenarios.py -q

# Same scenarios against the live 5-node Compose stack (needs Docker).
chaos-docker:
	python chaos/run_suite.py --mode docker --fail-on-invariant \
		--report docs/chaos-report-docker.md --json docs/chaos-measurements-docker.json

chaos-reset:
	sh chaos/reset_sandbox.sh

# Manual drills: sh-style helpers the runner uses under the hood.
chaos-netem:
	sh chaos/netem.sh apply --container $${CONTAINER:?set CONTAINER=...} \
		--delay $${DELAY:-50ms} --jitter $${JITTER:-10ms} --loss $${LOSS:-10%}

chaos-partition:
	sh chaos/partition.sh $${ACTION:?set ACTION=isolate|heal} \
		--project $${COMPOSE_PROJECT_NAME:-docker-incident-controller} --nodes $${NODES:?set NODES=agent-1,agent-2}

lint:
	ruff check .

compose-up:
	docker compose up --build

compose-down:
	docker compose down --volumes

health:
	curl -fsS http://localhost:8080/health

break-nginx:
	sh fault_injection/break_nginx_config.sh

break-app:
	sh fault_injection/enable_app_crash.sh

demo phase-d-demo:
	docker compose down --volumes
	docker compose up -d --build
	@echo "Waiting for services to start..."
	@for i in $$(seq 1 10); do if curl -fsS http://localhost:8080/health; then break; fi; sleep 2; done
	sh fault_injection/break_nginx_config.sh
	@echo "Waiting for nginx incident to resolve..."
	@for i in $$(seq 1 60); do \
		status=$$(curl -fsS "http://localhost:8000/incidents" | python -c "import json,sys; items=json.load(sys.stdin); print(next((x['status'] for x in items if x['type']=='NGINX_CONFIG_ERROR'), ''))" || true); \
		if [ "$$status" = "RESOLVED" ]; then break; fi; \
		if [ "$$status" = "FAILED" ] || [ "$$status" = "NEEDS_HUMAN" ]; then echo "Incident terminal failure: $$status"; exit 1; fi; \
		sleep 1; \
	done
	@for i in $$(seq 1 10); do if curl -fsS http://localhost:8080/health; then break; fi; sleep 2; done
	curl -fsS "http://localhost:8000/incidents?status=RESOLVED"
