FROM sentinelx-base:latest
COPY services/qa_api/ ./services/qa_api/
EXPOSE 8000
CMD ["uvicorn", "services.qa_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
