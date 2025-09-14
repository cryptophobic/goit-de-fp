FROM apache/airflow:2.9.3-python3.11

USER root
# Java для spark-submit
RUN apt-get update && apt-get install -y curl ca-certificates openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*

# Spark 3.3.0 + симлінки на CLI
ARG SPARK_VERSION=3.3.0
ARG HADOOP_VERSION=3
RUN curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
 | tar -xz -C /opt \
 && ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark \
 && ln -sf /opt/spark/bin/spark-submit /usr/local/bin/spark-submit \
 && ln -sf /opt/spark/bin/spark-class  /usr/local/bin/spark-class

# Драйвер до Postgres + провайдер Spark
RUN python3 -m pip install --no-cache-dir \
      psycopg2-binary apache-airflow-providers-apache-spark \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"

RUN apt-get update && apt-get install -y \
    curl ca-certificates openjdk-17-jre-headless procps \
  && rm -rf /var/lib/apt/lists/*

ENV SPARK_HOME=/opt/spark
ENV PATH="/opt/spark/bin:/usr/local/bin:/usr/bin:/bin:/home/airflow/.local/bin"
USER airflow
