FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ARG DUCKDB_VERSION=2.0.1

RUN set -eu \
    && apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir \
       "duckdb==${DUCKDB_VERSION}" \
       "pyarrow==19.0.1" \
       "numpy==2.2.4" \
       "boto3==1.37.23" \
       "pytest==8.3.5" \
       "psycopg[binary]==3.2.6" \
    && groupadd -g 1000 bench \
    && useradd -u 1000 -g 1000 -m -s /bin/bash bench \
    && mkdir -p /workspace /results \
    && chown -R 1000:1000 /workspace /results

USER 1000:1000
ENV HOME=/home/bench
WORKDIR /workspace

# Pré-instala extensões oficiais do DuckDB na imagem para execução determinística
RUN python3 -c "import duckdb; con = duckdb.connect(); \
    [con.execute(f'INSTALL {ext};') for ext in ('httpfs', 'postgres', 'ducklake', 'iceberg', 'delta')]; \
    print('DuckDB', duckdb.__version__, 'extensions installed')"
