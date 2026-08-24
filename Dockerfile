FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DBT_PROFILES_DIR=/app/transform

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq5 ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md /app/
COPY src /app/src
COPY transform /app/transform
COPY warehouse /app/warehouse
COPY analytics /app/analytics
COPY scripts /app/scripts

RUN pip install --no-cache-dir . .[transform]

ENTRYPOINT ["specimenflow"]
CMD ["--help"]
