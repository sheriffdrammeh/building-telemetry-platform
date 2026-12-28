.PHONY: test up down test-integration image chart cluster-up cluster-down \
	cluster-network deploy test-scaling

include deploy/kind/keda.mk

# --env-file /dev/null stops Compose from implicitly loading a .env file.
COMPOSE := docker compose --env-file /dev/null
HEALTH_URL := http://localhost:5300/health

IMAGE := telemetry-consumer
CHART := charts/telemetry-consumer
CLUSTER := telemetry
# Always named explicitly, so that no target can reach another cluster.
KUBECTL := kubectl --context kind-$(CLUSTER)
HELM := helm --kube-context kind-$(CLUSTER)
# The Compose service names, as pods see them.
EMULATOR_HOST := eventhubs-emulator
AZURITE_HOST := azurite
DEPLOY_VALUES := --values deploy/kind/values.yaml

# Unit tests only. No Docker needed.
test:
	uv run pytest

up:
	$(COMPOSE) up --detach
	@echo "Waiting for $(HEALTH_URL)"
	@for attempt in $$(seq 60); do \
		curl --fail --silent --max-time 2 --output /dev/null $(HEALTH_URL) && exit 0; \
		sleep 1; \
	done; \
	echo "The Event Hubs emulator did not become healthy:" >&2; \
	$(COMPOSE) logs --tail 20 eventhubs-emulator >&2; \
	exit 1
	uv run python scripts/create_checkpoint_container.py

# --volumes also removes Azurite's data. The emulator loses its events when it
# stops, so a checkpoint that survived would point at events that are gone.
# The kind node must leave the network first, or Compose cannot remove it.
down:
	@docker network disconnect telemetry-platform_default $(CLUSTER)-control-plane 2>/dev/null || true
	$(COMPOSE) down --volumes

# Requires `make up`, and no consumer in the cluster: both use the same consumer group.
test-integration:
	uv run pytest -m integration --ignore tests/scaling

image:
	docker build --tag $(IMAGE):dev .

# Checks the chart without a cluster.
chart:
	helm lint --strict $(CHART) --set image.tag=lint
	helm template telemetry-consumer $(CHART) $(DEPLOY_VALUES) --set image.tag=lint \
		--set emulator.host=$(EMULATOR_HOST),emulator.azuriteHost=$(AZURITE_HOST) >/dev/null

# Requires `make up`.
cluster-up:
	kind get clusters | grep -qx $(CLUSTER) || \
		kind create cluster --config deploy/kind/cluster.yaml --wait 120s
	$(MAKE) cluster-network
	$(HELM) upgrade --install keda keda --repo https://kedacore.github.io/charts \
		--version $(KIND_KEDA_VERSION) --namespace keda --create-namespace \
		--wait --timeout 5m >/dev/null
	$(KUBECTL) --namespace keda get pods

cluster-down:
	kind delete cluster --name $(CLUSTER)

# Lets pods resolve and reach the Compose services. Repeated by `make deploy`, because
# `make down` disconnects the node.
cluster-network:
	@docker network inspect telemetry-platform_default \
		--format '{{range .Containers}}{{println .Name}}{{end}}' \
		| grep -qx $(CLUSTER)-control-plane || \
		docker network connect telemetry-platform_default $(CLUSTER)-control-plane

# The tag is the image id, so that a changed image always replaces the pods.
deploy: image cluster-network
	$(KUBECTL) create namespace telemetry --dry-run=client --output yaml | $(KUBECTL) apply -f -
	TELEMETRY_EMULATOR_HOST=$(EMULATOR_HOST) TELEMETRY_AZURITE_HOST=$(AZURITE_HOST) \
		uv run python scripts/emulator_secret.py | $(KUBECTL) --namespace telemetry apply -f -
	$(KUBECTL) --namespace telemetry apply -f deploy/kind/results-pvc.yaml
	tag=$$(docker image inspect $(IMAGE):dev --format '{{.Id}}' | cut -c8-19) && \
	docker tag $(IMAGE):dev $(IMAGE):$$tag && \
	kind load docker-image $(IMAGE):$$tag --name $(CLUSTER) && \
	$(HELM) upgrade --install telemetry-consumer $(CHART) --namespace telemetry \
		$(DEPLOY_VALUES) --set image.repository=$(IMAGE),image.tag=$$tag \
		--set emulator.host=$(EMULATOR_HOST),emulator.azuriteHost=$(AZURITE_HOST) \
		--wait --timeout 3m

# Requires `make up` and `make cluster-up`. Run `make deploy` afterwards to go back to
# the normal values.
test-scaling: DEPLOY_VALUES += --values deploy/kind/values-scaling-test.yaml
test-scaling: deploy
	uv run pytest -m integration -s tests/scaling
