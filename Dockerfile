FROM python:3.11-slim

LABEL maintainer="data-engineering@cvshealth.com"
LABEL description="Healthcare event producer — publishes to GCP Pub/Sub"

# Security: run as non-root
RUN groupadd -r appuser && useradd -r -g appuser appuser

WORKDIR /app

# Install dependencies first (layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY config/  config/
COPY producer/ producer/
COPY pipeline/ pipeline/

# Minimal health-check server (responds on :8080/healthz)
COPY monitoring/healthz.py monitoring/healthz.py

RUN chown -R appuser:appuser /app
USER appuser

EXPOSE 8080

CMD ["python", "-m", "producer.event_producer"]
