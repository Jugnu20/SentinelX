FROM python:3.11-slim

# Prevent interactive prompts during apt
ENV DEBIAN_FRONTEND=noninteractive

# Model cache directory mounted from Docker volume
ENV TRANSFORMERS_CACHE=/models
ENV HF_HOME=/models

WORKDIR /app

# System deps for torch CPU + PIL + numpy
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ \
    libgomp1 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
# We pin numpy strictly to <2.0 (specifically 1.26.4) to avoid compatibility issues 
# with the pre-compiled torch/transformers versions used here.
RUN pip install --no-cache-dir \
    "numpy==1.26.4" \
    "torch==2.1.2+cpu" \
    --extra-index-url https://download.pytorch.org/whl/cpu

RUN pip install --no-cache-dir \
    transformers==4.37.2 \
    sentencepiece \
    accelerate \
    Pillow \
    requests \
    kafka-python==2.0.2 \
    confluent-kafka==2.3.0 \
    fastapi==0.109.0 \
    uvicorn==0.27.0 \
    prometheus-client==0.19.0 \
    python-dotenv==1.0.0 \
    structlog==23.2.0 \
    redis==5.0.1 \
    scikit-learn==1.4.0 \
    geopy==2.4.1 \
    apscheduler==3.10.4

# Copy shared config and utils from project root
COPY config/ ./config/
COPY shared/ ./shared/
COPY utils/ ./utils/
