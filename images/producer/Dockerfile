# Build context = src/producer. Công cụ demo/loadtest, chạy dưới dạng Job (gitops/jobs/producer), không phải dịch vụ thường trực.
FROM python:3.9-slim-bookworm

WORKDIR /app
# numpy phải ghim <2: pandas 1.3.0 build với numpy 1.x. Không cần python-schema-registry-client
# (import lười, chỉ khi SCHEMA_REGISTRY_ENABLED=true).
RUN pip install --no-cache-dir numpy==1.24.4 pandas==1.3.0 pyarrow==11.0.0 kafka-python==2.0.2 python-dotenv

RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app
COPY --chown=app:app produce.py /app/produce.py
COPY --chown=app:app avro_schemas /app/avro_schemas
COPY --chown=app:app data/sample.parquet /app/data/sample.parquet
USER app

ENTRYPOINT ["python", "-u", "produce.py"]
CMD ["--mode", "setup"]
