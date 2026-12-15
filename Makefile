# All Go commands run in the golang container (see docker-compose.yml).
export UID := $(shell id -u)
export GID := $(shell id -g)
DEV := docker compose run --rm dev

.DEFAULT_GOAL := help
.PHONY: help up down restart logs ps test race lint fmt tidy shell image

help: ## show this help
	@echo "Usage: make <target>"
	@echo
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## start dev stack (redis, 2x waiting-room, nginx, upstreams, prometheus)
	docker compose up -d
down: ## stop dev stack
	docker compose down
restart: ## restart waiting-room instances (after code changes)
	docker compose restart wr1 wr2
logs: ## follow waiting-room logs
	docker compose logs -f wr1 wr2
ps: ## show dev stack status
	docker compose ps
test: ## run tests
	$(DEV) go test ./...
race: ## run tests with race detector
	$(DEV) go test -race ./...
lint: ## run go vet
	$(DEV) go vet ./...
fmt: ## format code with gofmt
	$(DEV) gofmt -w cmd internal
tidy: ## go mod tidy
	$(DEV) go mod tidy
shell: ## open a shell in the Go container
	$(DEV) bash
image: ## build production image waiting-room:dev
	docker build -t waiting-room:dev .
