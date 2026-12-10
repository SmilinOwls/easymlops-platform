# Build context = images/mlflow (không cần mã nguồn)
FROM python:3.10-slim-bookworm
RUN pip install --no-cache-dir mlflow==2.19.0 psycopg2-binary==2.9.10 \
    azure-identity==1.19.0 azure-storage-blob==12.24.0 azure-storage-file-datalake==12.18.0
RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app
USER app
EXPOSE 5000
