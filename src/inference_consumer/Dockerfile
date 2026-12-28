# Build context: src/
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY inference_consumer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY inference_consumer/ ./
USER 10001
EXPOSE 8000
CMD ["python", "inference_consumer.py"]
