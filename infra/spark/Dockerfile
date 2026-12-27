# syntax=docker/dockerfile:1

FROM spark:4.0.5-python3

ADD --chmod=0644 \
    https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    /opt/spark/jars/postgresql-42.7.15.jar

ADD --chmod=0644 \
    https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar \
    /opt/spark/jars/hadoop-aws-3.4.1.jar

ADD --chmod=0644 \
    https://repo.maven.apache.org/maven2/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar \
    /opt/spark/jars/bundle-2.24.6.jar

ADD --chmod=0644 \
    https://repo.maven.apache.org/maven2/org/apache/spark/spark-hadoop-cloud_2.13/4.0.5/spark-hadoop-cloud_2.13-4.0.5.jar \
    /opt/spark/jars/spark-hadoop-cloud_2.13-4.0.5.jar