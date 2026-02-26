FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    confluent-kafka==2.3.0 \
    apscheduler==3.10.4

COPY config/ ./config/
COPY shared/ ./shared/
COPY services/briefing/ ./services/briefing/

ENV PYTHONPATH=/app
CMD ["python", "services/briefing/main.py"]
