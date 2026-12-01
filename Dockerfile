FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

RUN useradd --system --uid 10001 --create-home sampler \
    && mkdir -p /srv/data \
    && chown -R sampler:sampler /srv
USER sampler

ENV TAIL_DB_PATH=/srv/data/traces.db \
    TAIL_HOST=0.0.0.0 \
    TAIL_PORT=8000

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request,sys; \
sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

# One process only: staged spans live in this process's memory.
CMD ["python", "-m", "app"]
