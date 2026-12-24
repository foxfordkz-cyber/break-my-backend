FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PORT=8000

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev --no-install-project
COPY src/ ./src/
RUN uv sync --locked --no-dev

RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000
# One worker on purpose: with the default STATE_BACKEND=memory, state lives in process memory.
# The app writes its own JSON access line, so uvicorn's plain-text one is turned off.
# Only the app decides which proxy header to believe (TRUST_PROXY, CLIENT_IP_HEADER). uvicorn would
# also take X-Forwarded-For from anybody who connects from 127.0.0.1.
CMD ["sh", "-c", "exec /app/.venv/bin/uvicorn chaos_api.main:app --host 0.0.0.0 --port ${PORT} --workers 1 --no-access-log --no-proxy-headers"]
