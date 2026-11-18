# Same Jupyter/Spark family as the supplied course image; immutable cached release.
ARG BASE_SPARK_IMAGE=quay.io/jupyter/pyspark-notebook@sha256:aa260fd372d1eb5cc23ba3716ac27ff091c07a9cdb7b483199e91158d95b73a9
FROM ${BASE_SPARK_IMAGE}
ARG SPARK_VERSION=4.3.0
COPY requirements-runtime.txt /tmp/requirements-runtime.txt
RUN pip install --no-cache-dir -r /tmp/requirements-runtime.txt
# Download the matching connector once. Demonstration then works without internet.
RUN printf 'pass\n' > /tmp/empty.py \
 && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION} /tmp/empty.py \
 && mkdir -p /tmp/connector-jars \
 && find /home/${NB_USER} -path '*ivy*' -name '*.jar' \( -name 'spark-sql-kafka*' -o -name 'spark-token-provider-kafka*' -o -name 'kafka-clients*' -o -name 'commons-pool2*' \) -exec cp {} /tmp/connector-jars/ \;
USER root
RUN cp /tmp/connector-jars/*.jar /usr/local/spark/jars/ && rm -rf /tmp/connector-jars
COPY src /opt/energy/src
COPY infra/spark/spark-defaults.conf /usr/local/spark/conf/spark-defaults.conf
ENV PYTHONPATH=/opt/energy/src
USER ${NB_UID}
