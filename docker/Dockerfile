# Multi-stage build for patched Hadoop
FROM openjdk:11-jdk-slim AS builder
WORKDIR /app
# Using public hadoop binary to get the dependencies
RUN apt-get update && apt-get install -y wget &&     wget https://archive.apache.org/dist/hadoop/common/hadoop-3.4.1/hadoop-3.4.1.tar.gz &&     tar -xzf hadoop-3.4.1.tar.gz

# Compile patches
COPY patches/java/*.java /app/src/
RUN javac -cp "/app/hadoop-3.4.1/share/hadoop/hdfs/*:/app/hadoop-3.4.1/share/hadoop/common/*" /app/src/*.java -d /app/classes

# Final Image
FROM apache/hadoop:3.4.1
USER root
# Inject patches into the system
COPY --from=builder /app/classes/ /tmp/patch/
RUN cd /tmp/patch && jar -uvf /opt/hadoop/share/hadoop/hdfs/hadoop-hdfs-3.4.1.jar org/apache/hadoop/hdfs/server/blockmanagement/*.class
# Install python requirements for agents
COPY docs/requirements.txt /tmp/requirements.txt
RUN apt-get update && apt-get install -y python3-pip && pip3 install -r /tmp/requirements.txt
# Set up workspace
WORKDIR /opt/hadoop
