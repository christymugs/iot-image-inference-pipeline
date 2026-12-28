# Build context: src/
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
RUN pip install --no-cache-dir torch==2.16.0 --index-url https://download.pytorch.org/whl/cpu
COPY ml_server/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY ml_server/ ./
USER 10001
EXPOSE 5000
# One process keeps a single copy of the model and one metrics registry.
# Scale with replicas instead of gunicorn workers.
CMD ["gunicorn", "--bind=0.0.0.0:5000", "--workers=1", "--threads=8", "--timeout=30", "--worker-tmp-dir=/dev/shm", "--no-control-socket", "ml_server:create_app()"]
