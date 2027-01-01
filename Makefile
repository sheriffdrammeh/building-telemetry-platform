.PHONY: test up down test-integration image chart cluster-up cluster-down \
	cluster-network deploy test-scaling api-token benchmark

include deploy/kind/keda.mk

# --env-file /dev/null stops Compose from implicitly loading a .env file.
COMPOSE := docker compose --env-file /dev/null
HEALTH_URL := http://localhost:5300/health

IMAGE := telemetry-consumer
CHART := charts/telemetry-consumer
API_CHART := charts/telemetry-api
CLUSTER := telemetry
# Always named explicitly, so that no target can reach another cluster.
KUBECTL := kubectl --context kind-$(CLUSTER)
HELM := helm --kube-context kind-$(CLUSTER)
# The Compose service names, as pods see them.
EMULATOR_HOST := eventhubs-emulator
AZURITE_HOST := azurite
POSTGRES_HOST := postgres
HOST_VALUES = emulator.host=$(EMULATOR_HOST),emulator.azuriteHost=$(AZURITE_HOST),emulator.postgresHost=$(POSTGRES_HOST)
DEPLOY_VALUES := --values deploy/kind/values.yaml
ALERTING_VALUES := --values deploy/kind/values-alerting.yaml
API_VALUES := --values deploy/kind/values-api.yaml

# Unit tests only. No Docker needed.
test:
	uv run pytest

# Never prints a password. Existing password files are kept.
up:
	uv run python scripts/create_postgres_passwords.py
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
	$(COMPOSE) up --detach --wait postgres
	uv run python scripts/create_postgres_roles.py
	uv run python -m telemetry_pipeline.migrate --mode emulator

# --volumes also removes the data of PostgreSQL and Azurite. The emulator loses its
# events when it stops, so a checkpoint that survived would point at events that are gone.
# The kind node must leave the network first, or Compose cannot remove it.
down:
	@docker network disconnect telemetry-platform_default $(CLUSTER)-control-plane 2>/dev/null || true
	$(COMPOSE) down --volumes

# Requires `make up`, and no consumer in the cluster: they use the same consumer groups.
test-integration:
	uv run pytest -m integration --ignore tests/scaling

image:
	docker build --tag $(IMAGE):dev .

# Checks the charts without a cluster.
chart:
	helm lint --strict $(CHART) --set image.tag=lint
	helm lint --strict $(API_CHART) $(API_VALUES) --set image.tag=lint \
		--set emulator.postgresHost=$(POSTGRES_HOST)
	helm template telemetry-api $(API_CHART) $(API_VALUES) --set image.tag=lint \
		--set emulator.postgresHost=$(POSTGRES_HOST) >/dev/null
	helm template telemetry-consumer $(CHART) $(DEPLOY_VALUES) --set image.tag=lint \
		--set $(HOST_VALUES) >/dev/null
	helm template telemetry-alerting $(CHART) $(DEPLOY_VALUES) $(ALERTING_VALUES) \
		--set image.tag=lint --set $(HOST_VALUES) >/dev/null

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
	@# Only the passwords of the consumers and the API enter the cluster, each in its own
	@# Secret.
	@# kubectl reads the files itself.
	$(KUBECTL) --namespace telemetry create secret generic telemetry-postgres \
		--from-file=password=.secrets/postgres/telemetry_consumer \
		--dry-run=client --output yaml | $(KUBECTL) apply --server-side -f -
	$(KUBECTL) --namespace telemetry create secret generic telemetry-postgres-alerting \
		--from-file=password=.secrets/postgres/telemetry_alerting \
		--dry-run=client --output yaml | $(KUBECTL) apply --server-side -f -
	$(KUBECTL) --namespace telemetry create secret generic telemetry-postgres-api \
		--from-file=password=.secrets/postgres/telemetry_api \
		--dry-run=client --output yaml | $(KUBECTL) apply --server-side -f -
	@# A new key each time. Only its public part enters the cluster.
	uv run python scripts/local_issuer.py create
	uv run python scripts/local_issuer.py jwks | $(KUBECTL) --namespace telemetry \
		create configmap test-issuer --from-file=jwks.json=/dev/stdin \
		--dry-run=client --output yaml | $(KUBECTL) apply --server-side -f -
	uv run python -m telemetry_pipeline.migrate --mode emulator
	tag=$$(docker image inspect $(IMAGE):dev --format '{{.Id}}' | cut -c8-19) && \
	docker tag $(IMAGE):dev $(IMAGE):$$tag && \
	kind load docker-image $(IMAGE):$$tag $(IMAGE):dev --name $(CLUSTER) && \
	$(KUBECTL) --namespace telemetry apply -f deploy/kind/issuer.yaml && \
	$(KUBECTL) --namespace telemetry rollout restart deployment/test-issuer && \
	$(KUBECTL) --namespace telemetry rollout status deployment/test-issuer --timeout 2m && \
	$(HELM) upgrade --install telemetry-consumer $(CHART) --namespace telemetry \
		$(DEPLOY_VALUES) --set image.repository=$(IMAGE),image.tag=$$tag \
		--set $(HOST_VALUES) \
		--wait --timeout 3m && \
	$(HELM) upgrade --install telemetry-alerting $(CHART) --namespace telemetry \
		$(DEPLOY_VALUES) $(ALERTING_VALUES) \
		--set image.repository=$(IMAGE),image.tag=$$tag --set $(HOST_VALUES) \
		--wait --timeout 3m && \
	$(HELM) upgrade --install telemetry-api $(API_CHART) --namespace telemetry \
		$(API_VALUES) --set image.repository=$(IMAGE),image.tag=$$tag \
		--set emulator.postgresHost=$(POSTGRES_HOST) \
		--wait --timeout 3m

# Prints a token for the API in the local cluster. It is valid for one hour.
api-token:
	@uv run python scripts/local_issuer.py token

# Requires `make up` with an empty database, which it fills with 14 million rows. Run
# `make down` afterwards.
benchmark:
	uv run python tests/benchmark_api.py

# Requires `make up` and `make cluster-up`. Run `make deploy` afterwards to go back to
# the normal values.
test-scaling: DEPLOY_VALUES += --values deploy/kind/values-scaling-test.yaml
test-scaling: deploy
	uv run pytest -m integration -s tests/scaling
