# One image for every Python process of the project: app-a, app-b, gateways, publisher, event
# worker (Web), api, ray-head, ray-worker, coordinators (DPC). The command in compose.yaml selects
# the process. A Ray client must have the same Python and Ray versions as the cluster, and the
# workers must import the task code: one image from one uv.lock guarantees both.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/srv/.venv/bin:$PATH" \
    PYTHONPATH=/srv
WORKDIR /srv

# dependencies first: this layer is rebuilt only when pyproject.toml or uv.lock change
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache

COPY app ./app
RUN mkdir -p /data /faults

EXPOSE 8000
CMD ["python", "-m", "app.core.serve", "app.main_web:app"]
