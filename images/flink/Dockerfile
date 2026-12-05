# Build context = gốc repo ứng dụng (cần src/streaming)
FROM flink:1.17.1-scala_2.12-java11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip python-is-python3 \
    && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir apache-flink==1.17.1 kafka-python==2.0.2 loguru==0.7.0 python-dotenv
COPY src/streaming /opt/flink/usrlib/src/streaming
# Job dùng add_jars(os.getcwd()/src/streaming/connectors/config/jars); cwd của Flink là /opt/flink
COPY src/streaming/connectors/config/jars /opt/flink/src/streaming/connectors/config/jars
USER flink
