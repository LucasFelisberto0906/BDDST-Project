ARG UV_VERSION=latest

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv_binary

FROM python:3.12-slim

COPY --from=uv_binary /uv /uvx /bin/

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV UV_PYTHON_DOWNLOADS=never
ENV UV_LINK_MODE=copy
ENV PATH="/app/.venv/bin:${PATH}"

# Install project dependencies
COPY pyproject.toml uv.lock .python-version ./

RUN uv sync --locked --no-dev --no-install-project

# Copy ML layer source code
COPY src/ml_layer ./src/ml_layer

# Start the inference service
CMD ["python", "-m", "src.ml_layer.inference.consumer"]
