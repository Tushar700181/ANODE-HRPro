# ANODE HR-Pro: Portable Development Environment

This repository provides a portable, Dockerized environment for developing and benchmarking the **ANODE** framework and its **HR-Pro** extensions.

## Architecture

- **master-node**: Hadoop NameNode and YARN ResourceManager.
- **worker-1 to worker-4**: Hadoop DataNodes and NodeManagers.
  - `worker-1` is CPU-limited to 50% to simulate a straggler node for baseline testing.

## Getting Started

### Prerequisites
- Docker and Docker Compose installed.
- (Optional) GitHub Codespaces for remote development.

### Spinning up the Cluster
```bash
cd docker
docker-compose up --build -d
```

### Running Benchmarks
```bash
docker exec -it namenode python3 /opt/anode/benchmarks/demo_vanilla_vs_anode.py
```

## Key Components
- `patches/java/`: Custom HDFS block placement policy source.
- `agents/python/`: Monitoring and scaling logic agents.
- `config/hadoop/`: Optimized HDFS and YARN configurations.
