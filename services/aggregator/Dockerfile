FROM python:3.11-slim

WORKDIR /app

# Install dependencies from base if needed, but we can just use the base image pattern
# or define it here for simplicity since it's a lightweight service.
RUN pip install --no-cache-dir \
    confluent-kafka==2.3.0 \
    redis==5.0.1 \
    python-dotenv==1.0.0

COPY config/ ./config/
COPY shared/ ./shared/
COPY services/aggregator/ ./services/aggregator/

ENV PYTHONPATH=/app
CMD ["python", "services/aggregator/main.py"]
