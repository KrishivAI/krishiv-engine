# One image for the three engines. The Krishiv binary is mounted at run time (/opt/krishiv/krishiv), never baked in.
FROM ubuntu:26.04
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-venv ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir duckdb==2.0.0 polars==2.2.0 pyarrow
ENV PATH=/opt/venv/bin:$PATH
WORKDIR /work
