FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim

RUN useradd --create-home app && mkdir -p /app /warehouse /dagster && chown app /app /warehouse /dagster
USER app
WORKDIR /app

ENV PATH="/app/.venv/bin:$PATH" DAGSTER_HOME=/dagster WAREHOUSE_PATH=/warehouse/media.duckdb PYTHONUNBUFFERED=1

COPY --chown=app pyproject.toml uv.lock ./
RUN uv sync --frozen --no-cache
RUN python -c "import duckdb; [duckdb.execute(f'install {e}') for e in ('postgres', 'httpfs')]"

COPY --chown=app dagster.yaml /dagster/
COPY --chown=app . .

EXPOSE 3000
# Web UI and daemon (schedules, sensors, run queue) in one process.
CMD ["dagster", "dev", "--host", "0.0.0.0", "--port", "3000"]
