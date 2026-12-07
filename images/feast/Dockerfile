# Build context = src/feature_stores. Dùng chung cho: feature-retrieval (API), feast-ingest (Spark), feast-apply (Job).
FROM python:3.9-slim-bookworm

# Spark cần JRE
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /app /repo && chown -R app:app /app /repo
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=app:app . .
# Cấu hình thật được render lúc chạy (secret nằm ở Key Vault), không đóng gói vào image
RUN rm -f feature_store.yaml feature_store.docker.yaml

USER app
# Làm nóng cache Ivy: tránh tải Maven mỗi lần pod ingest khởi động
RUN python -c "from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[1]').config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-avro_2.12:3.5.0,org.apache.kafka:kafka-clients:3.4.0').getOrCreate(); s.stop()"

EXPOSE 8001
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8001"]
