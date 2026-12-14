# Spark on Kubernetes: driver, executors, history server and the replay producer all use this image
FROM apache/spark:3.5.4-scala2.12-java17-python3-ubuntu

USER root

RUN pip3 install --no-cache-dir \
    "numpy<2.0" pandas==2.2.3 pyarrow==14.0.1 kafka-python==2.2.15 python-dotenv==1.1.1 \
    requests==2.32.5 google-cloud-bigquery==3.40.0 lightgbm==4.5.0 defusedxml==0.7.1
# LightGBM, for the delay model that knows the day so far (ml/same_day.py)
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*

# Spark's Kafka source and what it needs
ENV MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.4/spark-sql-kafka-0-10_2.12-3.5.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.4/spark-token-provider-kafka-0-10_2.12-3.5.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
# Spark's Cassandra source, with its driver inside
ADD --chmod=644 ${MAVEN}/com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.1/spark-cassandra-connector-assembly_2.12-3.5.1.jar /opt/spark/jars/
# Spark's Elasticsearch source and sink, for Kibana
ADD --chmod=644 ${MAVEN}/org/elasticsearch/elasticsearch-spark-30_2.12/8.19.25/elasticsearch-spark-30_2.12-8.19.25.jar /opt/spark/jars/

COPY aviation_stack /opt/aero/aviation_stack
COPY batch /opt/aero/batch
COPY benchmarks /opt/aero/benchmarks
COPY mapreduce /opt/aero/mapreduce
COPY ml /opt/aero/ml
COPY serving /opt/aero/serving
COPY streaming /opt/aero/streaming
COPY us_bearu_monthly/app /opt/aero/us_bearu_monthly/app
ENV PYTHONPATH=/opt/aero

USER 185
