# Build context = gốc repo ứng dụng (cần src/streaming)
FROM flink:1.17.1-scala_2.12-java11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip python-is-python3 \
    && rm -rf /var/lib/apt/lists/*
# azure-*: ghi ADLS bằng Workload Identity (xem src/streaming/connectors/sinks/adls_sink.py)
RUN pip3 install --no-cache-dir apache-flink==1.17.1 kafka-python==2.0.2 loguru==0.7.0 python-dotenv \
    azure-identity==1.19.0 azure-storage-file-datalake==12.18.0
COPY src/streaming /opt/flink/usrlib/src/streaming
# Jar connector Kafka nằm trong /opt/flink/lib nên job không cần add_jars (utils/jars.py bỏ qua khi thư mục không tồn tại)
COPY src/streaming/connectors/config/jars/*.jar /opt/flink/lib/
USER flink
