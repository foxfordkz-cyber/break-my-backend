FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=8000

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY src/ ./src/
ENV PYTHONPATH=/app/src

RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s \
    CMD python -c "import urllib.request,os; urllib.request.urlopen(f'http://127.0.0.1:{os.environ.get(\"PORT\",\"8000\")}/healthz', timeout=2)"

# One worker on purpose: buckets, breakers and idempotency keys live in process memory.
# --proxy-headers is off: the app reads X-Forwarded-For itself with a fixed hop count.
CMD ["sh", "-c", "uvicorn chaos_api.main:app --host 0.0.0.0 --port ${PORT} --workers 1 --no-proxy-headers --timeout-graceful-shutdown 5"]
