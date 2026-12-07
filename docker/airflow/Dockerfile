# Spark 3.5.6 client: reuse the exact distribution shipped with the cluster
# image. This guarantees binary compatibility (serialVersionUID) between the
# Airflow driver and spark-master/spark-worker, and avoids downloading the
# 317 MB PySpark sdist (the Airflow 2.8.1 constraints pin pyspark==3.5.0).
FROM bitnamilegacy/spark:3.5 AS spark

FROM apache/airflow:2.8.1-python3.11

USER root
# procps is required by Spark's load-spark-env.sh (it calls `ps`)
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

# Copy only the Spark 3.5.6 client pieces (jars, scripts, PySpark) to keep the
# image smaller than a full Spark distribution (examples/R/kubernetes omitted).
COPY --from=spark /opt/bitnami/spark/bin /opt/spark/bin
COPY --from=spark /opt/bitnami/spark/jars /opt/spark/jars
COPY --from=spark /opt/bitnami/spark/python /opt/spark/python
COPY --from=spark /opt/bitnami/spark/conf /opt/spark/conf
COPY --from=spark /opt/bitnami/spark/RELEASE /opt/spark/RELEASE

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:$PATH \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j.zip

USER airflow

# The DAG launches jobs with BashOperator + spark-submit (no Spark provider
# required). PySpark 3.5.6 comes from /opt/spark/python, not from pip.
