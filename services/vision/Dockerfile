FROM sentinelx-base:latest
RUN pip install --no-cache-dir Pillow requests
COPY services/vision/ ./services/vision/
CMD ["python", "-m", "services.vision.main"]
