.PHONY: api once worker raft proto test unit raft-test integration lint compose-up compose-down demo phase-d-demo health break-nginx break-app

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
