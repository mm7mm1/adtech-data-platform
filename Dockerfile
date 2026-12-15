# One image for every unit; the Cloud Run job's arguments pick the collector or the build.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml README.md ./
COPY adtech ./adtech
# The jobs write to BigQuery (ADTECH_WAREHOUSE=bigquery, set by infra/terraform), so the image carries its client.
RUN pip install --no-cache-dir '.[bigquery]' && useradd --create-home --uid 10001 runner

USER runner
WORKDIR /home/runner
ENTRYPOINT ["adtech"]
