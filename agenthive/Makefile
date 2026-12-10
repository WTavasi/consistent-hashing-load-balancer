# AgentHive. Run these from the agenthive/ folder (or `make -C agenthive <target>`).
ROOT      := ..
PY        ?= python3
IMAGE     := agenthive:latest
CLUSTER   := agenthive
NS        := agenthive

.PHONY: help local redis test compose-up compose-down image kind-up kind-deploy kind-down \
        metrics-server autoscale visitors visitors-local chaos logs claude

help:
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

# ---------- no containers ----------

redis: ## start a throwaway Redis in Docker on :6379 (skip if you have redis-server)
	docker run -d --rm --name agenthive-redis-dev -p 6379:6379 redis:7-alpine

local: ## run router + 3 hive pods as local processes (needs Redis on :6379)
	cd $(ROOT) && MEMBERSHIP=local $(PY) -m agenthive.router

visitors-local: ## send visitor chats to the local router
	cd $(ROOT) && $(PY) -m agenthive.visitors --router http://localhost:8080 --rps 30

test: ## run the test suite (no Docker or Redis needed)
	cd $(ROOT) && $(PY) -m pytest agenthive/tests -q

# ---------- Docker Compose ----------

compose-up: ## Redis + router in Docker; the router starts hive containers itself
	docker compose -f docker-compose.yml up --build

compose-down:
	docker compose -f docker-compose.yml down

# ---------- Kubernetes (kind) ----------

image:
	docker build -f Dockerfile -t $(IMAGE) $(ROOT)

kind-up: ## create a 3-node kind cluster and deploy everything (http://localhost:8080)
	kind get clusters | grep -qx $(CLUSTER) || kind create cluster --config kind-config.yaml
	$(MAKE) kind-deploy

kind-deploy: image ## rebuild the image, load it into kind and (re)deploy
	kind load docker-image $(IMAGE) --name $(CLUSTER)
	kubectl apply -f k8s/
	kubectl -n $(NS) rollout restart statefulset/hive deployment/router
	kubectl -n $(NS) rollout status statefulset/hive --timeout=120s
	kubectl -n $(NS) rollout status deployment/router --timeout=120s
	@echo "AgentHive is up: http://localhost:8080"

metrics-server: ## install metrics-server (needed by the autoscaler)
	kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
	kubectl -n kube-system patch deployment metrics-server --type=json \
	  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'

autoscale: ## turn on the HorizontalPodAutoscaler for hive pods
	kubectl apply -f k8s/addons/hpa.yaml

visitors: ## run the visitor crowd inside the cluster (drives the autoscaler)
	kubectl apply -f k8s/addons/visitors.yaml
	kubectl -n $(NS) logs -f deploy/visitors

chaos: ## delete a random hive pod every 20 s (Ctrl+C to stop)
	while true; do \
	  pod=$$(kubectl -n $(NS) get pods -l app=hive -o name | sort -R | head -n1); \
	  echo "killing $$pod"; kubectl -n $(NS) delete $$pod --grace-period=0 --force; sleep 20; \
	done

claude: ## switch agent brains to Claude (export ANTHROPIC_API_KEY first)
	kubectl -n $(NS) create secret generic anthropic --from-literal=api-key="$$ANTHROPIC_API_KEY" \
	  --dry-run=client -o yaml | kubectl apply -f -
	kubectl -n $(NS) patch configmap agenthive -p '{"data":{"brain":"claude"}}'
	kubectl -n $(NS) rollout restart statefulset/hive

logs: ## follow router logs
	kubectl -n $(NS) logs -f deploy/router

kind-down: ## delete the kind cluster
	kind delete cluster --name $(CLUSTER)
