# Bước 2.1–2.3 | Mạnh | Môi trường chạy Spark Batch, Structured Streaming, API và test end-to-end.
#
# Đầu vào
# - python:3.13-slim-bookworm (Python 3.13) và JDK 17 lấy từ eclipse-temurin:17-jre.
#
# Đầu ra
# - Image có PySpark 4.0.1 (Scala 2.13), connector Kafka cho Structured Streaming, psycopg2 để ghi
#   PostgreSQL và pytest cho tests/test_pipeline_contract.py. PYTHONPATH gồm /workspace/src.
# - Giữ các version khớp requirements-pipeline.txt ở gốc repo (máy cài trực tiếp, CI).
#
# Cách dùng (chạy tại thư mục gốc repo)
#   docker build -t nyc-taxi-spark:py313 docker/spark
#   docker run --rm -v "$PWD":/workspace nyc-taxi-spark:py313 python tests/e2e_pipeline.py
FROM python:3.13-slim-bookworm AS spark

COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN pip install --no-cache-dir "pyspark==4.0.1" "py4j==0.10.9.9" "psycopg2-binary==2.9.10" "pytest==8.3.5"

# Connector Kafka khớp Spark 4.0.1 / Scala 2.13, tải sẵn để chạy stream không cần mạng.
# Version kafka-clients và commons-pool2 lấy theo pom của spark-sql-kafka-0-10_2.13:4.0.1.
ARG MAVEN=https://repo1.maven.org/maven2
RUN python -c "import os, pyspark, urllib.request; \
jars = os.path.join(os.path.dirname(pyspark.__file__), 'jars'); \
paths = ['org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar', \
         'org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar', \
         'org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar', \
         'org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar']; \
[urllib.request.urlretrieve('${MAVEN}/' + p, os.path.join(jars, p.rsplit('/', 1)[1])) for p in paths]"

ENV PYTHONPATH=/workspace/src \
    PYSPARK_PYTHON=python3 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Chạy bằng user thường, cùng uid với image Spark chính thức.
RUN useradd --create-home --uid 185 spark
WORKDIR /workspace
USER spark

# Compose provides the requirements file through this named build context.
FROM spark AS mvp
USER root
COPY --from=dependencies requirements-ingestion.txt /tmp/requirements-ingestion.txt
RUN pip install --no-cache-dir -r /tmp/requirements-ingestion.txt
USER spark

# Preserve "docker build docker/spark" as the standalone Spark demo.
FROM spark AS standalone
