FROM sentinelx-base:fix
RUN pip install --no-cache-dir Pillow requests
COPY services/vision/ ./services/vision/
CMD ["python", "-m", "services.vision.main"]
