ARG STRIMZI_TAG=0.45.0-kafka-3.9.0
FROM quay.io/strimzi/kafka:${STRIMZI_TAG}
USER root:root
ARG DBZ_VERSION=2.7.3.Final
# TODO: pin SHA-512 của tarball (supply-chain)
RUN curl -fsSL "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DBZ_VERSION}/debezium-connector-postgres-${DBZ_VERSION}-plugin.tar.gz" \
    | tar -xz -C /opt/kafka/plugins/
# TODO: ADLS sink connector (xem README "Quyết định còn mở")
USER 1001
