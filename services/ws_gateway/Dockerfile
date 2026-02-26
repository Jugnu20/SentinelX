FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.109.0 \
    uvicorn==0.27.0 \
    confluent-kafka==2.3.0 \
    websockets

COPY config/ ./config/
COPY shared/ ./shared/
COPY services/ws_gateway/ ./services/ws_gateway/

ENV PYTHONPATH=/app
CMD ["uvicorn", "services.ws_gateway.main:app", "--host", "0.0.0.0", "--port", "8000"]
