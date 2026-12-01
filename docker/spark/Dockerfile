FROM apache/spark:3.5.8-scala2.12-java17-python3-ubuntu
USER root
RUN mkdir -p /opt/lab/ivy /opt/lab/checkpoints /opt/lab/output && chown -R 185:0 /opt/lab
USER 185
ENV HOME=/opt/lab
# Resolve the connector at build time, rather than during each lab.
RUN printf 'System.exit(0)\n' > /opt/lab/resolve.scala && \
    /opt/spark/bin/spark-shell --master 'local[1]' \
      --conf spark.jars.ivy=/opt/lab/ivy \
      --conf spark.ui.enabled=false \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,org.postgresql:postgresql:42.7.5 \
      -i /opt/lab/resolve.scala </dev/null
WORKDIR /opt/lab
