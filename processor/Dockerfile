FROM bitnami/spark:3.4.1
USER root
RUN apt-get update && apt-get install -y wget
RUN wget https://jdbc.postgresql.org/download/postgresql-42.6.0.jar -O /opt/bitnami/spark/jars/postgresql-42.6.0.jar

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY spark_job.py .
CMD ["spark-submit", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1", "--driver-class-path", "/opt/bitnami/spark/jars/postgresql-42.6.0.jar", "spark_job.py"]
