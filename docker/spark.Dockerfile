# Étape 1 : compile le code Scala (aucune installation de Scala ou sbt sur votre PC)
FROM eclipse-temurin:17-jdk-jammy AS compilation
ADD https://github.com/sbt/sbt/releases/download/v1.10.7/sbt-1.10.7.tgz /tmp/sbt.tgz
RUN tar -xzf /tmp/sbt.tgz -C /opt
WORKDIR /code
COPY spark/ ./
RUN /opt/sbt/bin/sbt -batch package

# Étape 2 : image Spark avec les connecteurs Kafka et Cassandra
FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu
USER root
RUN mkdir -p /opt/ivy /opt/app /opt/spark/conf && chown spark:spark /opt/ivy
COPY docker/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
ENV LC_ALL=C.UTF-8
USER spark
# Ce petit calcul de Pi sert à télécharger les connecteurs une fois pour toutes dans l'image
RUN /opt/spark/bin/spark-submit --class org.apache.spark.examples.SparkPi \
      $(ls /opt/spark/examples/jars/spark-examples_*.jar) 2
COPY --from=compilation /code/target/scala-2.12/fraude_2.12-1.0.jar /opt/app/fraude.jar
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
