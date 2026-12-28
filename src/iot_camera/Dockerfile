# Build context: the repository root, because the dataset script lives in ml/
FROM python:3.12-slim AS dataset
RUN pip install --no-cache-dir numpy==2.5.5
COPY ml/prepare_data.py /
RUN python /prepare_data.py /data --test-only

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY src/iot_camera/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=dataset /data /data
COPY src/common/ common/
COPY src/iot_camera/ ./
USER 10001
CMD ["python", "iot_camera.py"]
