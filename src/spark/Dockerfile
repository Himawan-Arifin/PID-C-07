FROM apache/spark:3.5.1-python3

USER root
WORKDIR /app

COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# Pre-download Kafka connector JARs saat build agar startup cepat & stabil
RUN python3 -c "open('/tmp/fetch.py', 'w').write('print(\"JARs ready\")')" && \
    /opt/spark/bin/spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      --conf spark.jars.ivy=/tmp/ivy \
      /tmp/fetch.py && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/ivy /tmp/fetch.py

COPY streaming_job.py .

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/app/streaming_job.py"]