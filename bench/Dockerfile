# The engines bench.py compares, each in the release its version names, the newest at
# the time of the last run. Built from the repository's root and run with the data, the
# repository and a basalt binary mounted (bench/README.md, "Running").
FROM python:3.12-slim

ARG DUCKDB=2.0.1
ARG CLICKHOUSE=26.12.11.7
ARG POLARS=2.2.0
ARG DATAFUSION=56.0.0

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir "duckdb==$DUCKDB" "polars==$POLARS" "datafusion==$DATAFUSION" pyarrow==27.0.0 deltalake==1.7.0 "pyiceberg[pyarrow,sql-sqlite]==0.12.0" connectorx==0.4.7 adbc-driver-postgresql==1.13.0
RUN curl -fsSL "https://github.com/duckdb/duckdb/releases/download/v$DUCKDB/duckdb-cli-linux-amd64.tar.gz" | tar -xz -C /usr/local/bin \
 && curl -fsSL "https://github.com/ClickHouse/ClickHouse/releases/download/v$CLICKHOUSE-stable/clickhouse-common-static-$CLICKHOUSE-amd64.tgz" | tar -xz -C /usr/local/bin --strip-components=3 "clickhouse-common-static-$CLICKHOUSE/usr/bin/clickhouse"

ENV HOME=/home/bench
RUN mkdir -p $HOME && duckdb -c "INSTALL tpch; INSTALL iceberg; INSTALL delta; INSTALL avro; INSTALL httpfs; INSTALL postgres; INSTALL mysql;" && chmod -R a+rwX $HOME
ENTRYPOINT ["python3", "bench/bench.py"]
