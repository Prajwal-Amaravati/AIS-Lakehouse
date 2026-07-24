FROM apache/spark:3.5.3-python3

USER root

# Iceberg Spark runtime + AWS bundle (S3FileIO). Baked in so jobs don't
# download hundreds of MB at submit time — matters when you run many batches.
ARG ICEBERG_VERSION=1.6.1
RUN set -eux; \
    cd /opt/spark/jars; \
    BASE=https://repo1.maven.org/maven2/org/apache/iceberg; \
    curl -fSL -O ${BASE}/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar; \
    curl -fSL -O ${BASE}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
