FROM python:3.11-slim

WORKDIR /app

# The base image already has redis, scikit-learn, and geopy if updated correctly.
# But we ensure it here for safety.
RUN pip install --no-cache-dir \
    redis==5.0.1 \
    scikit-learn==1.4.0 \
    geopy==2.4.1 \
    confluent-kafka==2.3.0

COPY config/ ./config/
COPY shared/ ./shared/
COPY services/geo_cluster/ ./services/geo_cluster/

ENV PYTHONPATH=/app
CMD ["python", "services/geo_cluster/main.py"]
