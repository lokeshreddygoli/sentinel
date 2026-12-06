.PHONY: help verify proto arbiter-test arbiter-int-test tollgate-test tollgate-bench certs up up-mtls down chaos perf

help:
	@echo "Sentinel targets:"
	@echo "  verify           Run proto lint, Java build/unit tests/spotless, Go vet/tests"
	@echo "  proto            Run buf lint and regenerate Go protobuf stubs"
	@echo "  arbiter-test     Run Arbiter spotlessCheck + Gradle unit tests"
	@echo "  arbiter-int-test Run Arbiter PostgreSQL Testcontainers integration suite"
	@echo "  tollgate-test    Run Go vet and tests across all Tollgate modules"
	@echo "  tollgate-bench   Run Go microbenchmarks on tokenbucket"
	@echo "  certs            Generate local mTLS CA and node certificates"
	@echo "  up               Start 3-node Compose dev stack (Postgres, Arbiter, Tollgate-1..3, Prometheus, Grafana)"
	@echo "  up-mtls          Start Compose stack with mTLS enforced"
	@echo "  down             Stop Compose stack"
	@echo "  chaos            Run automated chaos suite against Compose stack"
	@echo "  perf             Run k6 sustained + hot-tenant load suites"

proto:
	cd proto && buf lint && buf generate

arbiter-test:
	cd arbiter && chmod +x gradlew && ./gradlew spotlessCheck test --no-daemon

arbiter-int-test:
	cd arbiter && chmod +x gradlew && ./gradlew :application:integrationTest --no-daemon

tollgate-test:
	cd tollgate && go vet ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/... && go test -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...

tollgate-bench:
	cd tollgate && go test -run=^$$ -bench=. -benchmem ./tokenbucket/...

certs:
	bash scripts/generate-certs.sh infra/certificates/generated all

up:
	docker compose -f infra/docker-compose/docker-compose.yml up -d --build

up-mtls: certs
	docker compose -f infra/docker-compose/docker-compose.yml -f infra/docker-compose/docker-compose.mtls.yml up -d --build

down:
	docker compose -f infra/docker-compose/docker-compose.yml down

chaos:
	bash tests/chaos/run-chaos-suite.sh

perf:
	k6 run tests/performance/sustained.js
	k6 run tests/performance/multi-gateway-hot-tenant.js

verify:
	bash scripts/verify-all.sh
