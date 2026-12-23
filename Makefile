.PHONY: test up down test-integration

# --env-file /dev/null stops Compose from implicitly loading a .env file.
COMPOSE := docker compose --env-file /dev/null
HEALTH_URL := http://localhost:5300/health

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
down:
	$(COMPOSE) down --volumes

# Requires `make up`.
test-integration:
	uv run pytest -m integration
