FROM python:3.12-slim

# gcc and make are the toolchain of the demonstration jobs (plan/01, D01.7).
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev make \
    && rm -rf /var/lib/apt/lists/*

# On a slow link the 79 MB Ray wheel can stall longer than pip's default 15 s
# read timeout. ARG, not ENV: pip sees them while building, the image keeps
# none of them (plan/18, D18.1).
ARG PIP_DEFAULT_TIMEOUT=300
ARG PIP_RETRIES=10

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# coverage only for messuring in CI, not intended for the final system (plan/15 D15.20).
COPY requirements-dev.txt /tmp/requirements-dev.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dev.txt

# Ray reports usage statistics by default; this project sends none.
# PYTHONPATH lets the processes Ray starts on every node import dpes (D07.11).
ENV RAY_USAGE_STATS_ENABLED=0 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app
COPY dpes dpes
COPY tests tests
COPY experiments experiments
COPY examples examples

# Links the package published on GHCR to this repository (plan/18, D18.5).
# Last, so that it invalidates no cached layer.
LABEL org.opencontainers.image.source="https://github.com/sebagonz106/Distributed-Process-Execution-System"
