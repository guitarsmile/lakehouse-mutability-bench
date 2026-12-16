FROM apache/spark:4.0.5-python3@sha256:45eb1b8261a89bc7692be05aa4664676856f1c886cecc7b97b4e10f635b45b3c

USER root

ARG DELTA_VERSION=4.4.1
ARG ICEBERG_VERSION=1.12.0
ARG HADOOP_AWS_VERSION=3.4.1
ARG AWS_SDK_V2_VERSION=2.25.53
ARG PG_JDBC_VERSION=42.7.15

RUN set -eu \
    && curl -fsSL -o "/opt/spark/jars/delta-spark_4.0_2.13-${DELTA_VERSION}.jar" \
       "https://repo1.maven.org/maven2/io/delta/delta-spark_4.0_2.13/${DELTA_VERSION}/delta-spark_4.0_2.13-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/delta-storage-${DELTA_VERSION}.jar" \
       "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/delta-kernel-api-${DELTA_VERSION}.jar" \
       "https://repo1.maven.org/maven2/io/delta/delta-kernel-api/${DELTA_VERSION}/delta-kernel-api-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/delta-kernel-defaults-${DELTA_VERSION}.jar" \
       "https://repo1.maven.org/maven2/io/delta/delta-kernel-defaults/${DELTA_VERSION}/delta-kernel-defaults-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/delta-kernel-unitycatalog-${DELTA_VERSION}.jar" \
       "https://repo1.maven.org/maven2/io/delta/delta-kernel-unitycatalog/${DELTA_VERSION}/delta-kernel-unitycatalog-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar" \
       "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
       "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
       "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/bundle-${AWS_SDK_V2_VERSION}.jar" \
       "https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar" \
    && curl -fsSL -o "/opt/spark/jars/postgresql-${PG_JDBC_VERSION}.jar" \
       "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar" \
    && printf '%s\n' \
       '19c93b5e6740bb3001d3deca0b8c3fa5470197c520ffa36ffa58df98e91ae459  /opt/spark/jars/delta-kernel-api-4.4.1.jar' \
       '329995bbc9b2e5d74a9a7c9e968574c1e438bbb183aaf1b2c629a87ce8558fe2  /opt/spark/jars/delta-kernel-defaults-4.4.1.jar' \
       '4d92b9248f8a5f9b3043fea2bb7666f0db26f5491e279c30868280be35450368  /opt/spark/jars/delta-kernel-unitycatalog-4.4.1.jar' \
       'd0766b4b0ace348dca7a5851418767e1eea170c7303c4771cda2934f49627ce8  /opt/spark/jars/delta-spark_4.0_2.13-4.4.1.jar' \
       'f585818d646cb3625b305270ec24f3e6f0b6ea63ed9bac1ae8f340f8faaeae8f  /opt/spark/jars/delta-storage-4.4.1.jar' \
       'dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957  /opt/spark/jars/iceberg-aws-bundle-1.12.0.jar' \
       '3f50e93e8ed322ae0da0e380f1b6c27116404329c62e55f0586697b1b8378306  /opt/spark/jars/iceberg-spark-runtime-4.0_2.13-1.12.0.jar' \
       '01334a07e179cae2b7e251f24857f11e3759108c9d6a79dcbe362a4295227da2  /opt/spark/jars/hadoop-aws-3.4.1.jar' \
       '3c3cdabca0c3c690f1ecb9f428dfac0ea2498d56d36a10e9739863d33acdb811  /opt/spark/jars/bundle-2.25.53.jar' \
       '9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881  /opt/spark/jars/postgresql-42.7.15.jar' \
       | sha256sum -c -

RUN set -eu \
    && pip install --no-cache-dir \
       "boto3==1.37.23" \
       "pytest==8.3.5" \
       "numpy==2.2.4" \
       "pyarrow==19.0.1" \
       "psycopg[binary]==3.2.6" \
       "importlib_metadata==8.6.1" \
    && pip install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}" \
    && if ! getent group 1000 >/dev/null; then groupadd -g 1000 bench; fi \
    && if ! getent passwd 1000 >/dev/null; then useradd -u 1000 -g 1000 -m -s /bin/bash bench; fi \
    && mkdir -p /workspace /results /tmp/spark-events \
    && chown -R 1000:1000 /workspace /results /tmp/spark-events

USER 1000:1000
WORKDIR /workspace
