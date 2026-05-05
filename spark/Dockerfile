FROM bitnami/spark:3.5

USER root

ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /opt/bitnami/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/bitnami/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/bitnami/spark/jars/
ADD https://jdbc.postgresql.org/download/postgresql-42.7.1.jar /opt/bitnami/spark/jars/

RUN chmod 644 /opt/bitnami/spark/jars/iceberg-*.jar \
    /opt/bitnami/spark/jars/hadoop-aws-*.jar \
    /opt/bitnami/spark/jars/aws-java-sdk-bundle-*.jar \
    /opt/bitnami/spark/jars/postgresql-*.jar

RUN useradd -u 1001 -m -d /home/spark -s /bin/bash spark

USER 1001
