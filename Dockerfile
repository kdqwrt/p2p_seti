# Sprint 7: Linux experimental node image.

FROM python:3.14-slim@sha256:03d49e06b761277805c529646a538515c22d7b1e2240fc62b704b0e027a2ae2e

LABEL org.opencontainers.image.title="P2P SETI"
LABEL org.opencontainers.image.description="Secure P2P overlay network experimental node"
LABEL org.opencontainers.image.version="sprint7"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/src \
    PIP_NO_CACHE_DIR=1 \
    DEBIAN_FRONTEND=noninteractive

WORKDIR /app

# Network diagnostics and controlled network degradation.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        iproute2 \
        iptables \
        nftables \
        iputils-ping \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies.
COPY requirements.txt /app/requirements.txt

RUN python -m pip install \
    --no-cache-dir \
    -r /app/requirements.txt

# Copy only application files.
COPY pyproject.toml /app/pyproject.toml
COPY main.py /app/main.py
COPY src/p2p /app/src/p2p

# Prepare runtime directories.
RUN mkdir -p \
    /runtime/state \
    /runtime/logs \
    /runtime/config \
    /runtime/files

# Verify application imports during the build.
RUN python -c "from p2p.config import NodeConfig; from p2p.node.node import Node; print('P2P imports: OK')"

STOPSIGNAL SIGINT

ENTRYPOINT ["python", "-u", "/app/main.py"]

CMD ["--help"]