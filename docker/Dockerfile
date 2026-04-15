# Multi-stage build for patched Hadoop

# ── Stage 1: Builder (eclipse-temurin has full JDK + apt-get) ────────────────
FROM eclipse-temurin:11-jdk-focal AS builder
WORKDIR /app

# Copy and extract Hadoop (local tarball, no wget needed)
COPY docker/hadoop-3.4.1.tar.gz /app/hadoop-3.4.1.tar.gz
RUN tar -xzf hadoop-3.4.1.tar.gz && rm hadoop-3.4.1.tar.gz

# Compile ANODE patches against Hadoop JARs
COPY patches/java/*.java /app/src/
RUN mkdir -p /app/classes && \
    javac --release 8 -cp "/app/hadoop-3.4.1/share/hadoop/hdfs/*:\
/app/hadoop-3.4.1/share/hadoop/hdfs/lib/*:\
/app/hadoop-3.4.1/share/hadoop/common/*:\
/app/hadoop-3.4.1/share/hadoop/common/lib/*:\
/app/hadoop-3.4.1/share/hadoop/mapreduce/*:\
/app/hadoop-3.4.1/share/hadoop/yarn/*" \
    /app/src/*.java -d /app/classes

# Patch the JAR here in the builder — jar tool available in JDK
RUN cp /app/hadoop-3.4.1/share/hadoop/hdfs/hadoop-hdfs-3.4.1.jar \
        /app/hadoop-hdfs-patched.jar && \
    cd /app/classes && \
    jar -uvf /app/hadoop-hdfs-patched.jar \
        org/apache/hadoop/hdfs/server/blockmanagement/*.class

# Install Python packages into a portable target directory
COPY docs/requirements.txt /app/requirements.txt
RUN apt-get update && apt-get install -y python3-pip && \
    pip3 install --target=/app/python-packages -r /app/requirements.txt && \
    rm -rf /var/lib/apt/lists/*

# ── Stage 2: Final Image (eclipse-temurin has proper GLIBC for Python3) ────────
FROM eclipse-temurin:11-jdk-focal
USER root

# Copy Hadoop from builder
COPY --from=builder /app/hadoop-3.4.1 /opt/hadoop

# Copy patched HDFS JAR
COPY --from=builder /app/hadoop-hdfs-patched.jar \
    /opt/hadoop/share/hadoop/hdfs/hadoop-hdfs-3.4.1.jar

# Copy Python packages installed in builder
COPY --from=builder /app/python-packages /opt/anode/python-packages

# Install Python3 (already available in eclipse-temurin)
RUN apt-get update && apt-get install -y python3 && rm -rf /var/lib/apt/lists/*

# Make Python packages importable
ENV PYTHONPATH=/opt/anode/python-packages
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$HADOOP_HOME/bin:$PATH

# Create a startup script for namenode that formats if needed
RUN printf '#!/bin/bash\nif [ ! -f /opt/hadoop/data/name/current/VERSION ]; then\n  echo "Namenode not formatted, formatting now..."\n  /opt/hadoop/bin/hdfs namenode -format -force\nfi\nexec /opt/hadoop/bin/hdfs namenode\n' > /opt/hadoop/bin/start-namenode.sh && \
chmod +x /opt/hadoop/bin/start-namenode.sh

WORKDIR /opt/hadoop
