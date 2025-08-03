FROM flink:1.16.0-scala_2.12

COPY ./flink-jars /opt/flink/lib

RUN apt-get update && apt-get install -y tree
