# Spark Connect DDL and S3A for the local MinIO integration. Fetch jars at build time.
FROM apache/spark:4.0.1
USER root
ADD https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.13/4.0.0/delta-spark_2.13-4.0.0.jar /opt/spark/jars/delta-spark.jar
ADD https://repo.maven.apache.org/maven2/io/delta/delta-storage/4.0.0/delta-storage-4.0.0.jar /opt/spark/jars/delta-storage.jar
ADD https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar /opt/spark/jars/hadoop-aws.jar
ADD https://repo.maven.apache.org/maven2/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar /opt/spark/jars/aws-bundle.jar
RUN chmod 644 /opt/spark/jars/delta-*.jar /opt/spark/jars/hadoop-aws.jar /opt/spark/jars/aws-bundle.jar
USER spark
