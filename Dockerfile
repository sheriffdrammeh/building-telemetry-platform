FROM ghcr.io/astral-sh/uv:0.13.17 AS uv

FROM python:3.13.18-slim-trixie AS build
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
COPY pyproject.toml uv.lock ./
# Dependencies only. The project's own wheel contains just telemetry_core, so the
# packages are copied instead. The simulator is a development tool and stays out.
RUN uv sync --frozen --no-dev --no-install-project
COPY src/telemetry_core src/telemetry_core
COPY src/telemetry_pipeline src/telemetry_pipeline
COPY src/telemetry_api src/telemetry_api
RUN python -m compileall -q src

FROM python:3.13.18-slim-trixie
COPY --from=build /app /app
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONPATH=/app/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
# A number, because Kubernetes cannot check runAsNonRoot against a user name.
USER 10001:10001
# The storage consumer. The charts replace it for the alerting consumer and the API.
ENTRYPOINT ["python", "-m", "telemetry_pipeline.consumer"]
