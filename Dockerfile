# The v2 web app (app/), built to static files. Only its dist/ reaches the
# image below; Node does not.
FROM node:22-slim AS app
WORKDIR /build/app
COPY app/package.json app/package-lock.json ./
RUN npm ci
COPY app/ ./
RUN npm run build

FROM ghcr.io/astral-sh/uv:python3.14-bookworm-slim

WORKDIR /app

# Install dependencies (cached layer)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Copy source
COPY juice/ juice/

# The built app, where juice looks for it (juice/app_files.py: app/dist)
COPY --from=app /build/app/dist app/dist

# Install the project itself
RUN uv sync --frozen --no-dev

EXPOSE 8000

# Straight from the venv: `uv run` would first install the dev tools the build
# left out, so juice could not start while PyPI was down.
CMD ["/app/.venv/bin/juice", "serve", "--db", "/data/juice.duckdb"]
