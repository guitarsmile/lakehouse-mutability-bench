"""Gates 4 e 5: DuckLake 1.1 (PostgreSQL 17 + RustFS, inlining=0 vs default)
e leitura cruzada em DuckDB 2.0.1 das tabelas Delta e Iceberg geradas pelo Spark."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import duckdb
import psycopg

from bench.generate_pilot import duckdb_checksum_sql
from bench.s3_accounting import S3AccountingWindow, inspect_s3_prefix

NUM_BATCHES = 3


def configure_duckdb(con: duckdb.DuckDBPyConnection) -> None:
    for ext in ("httpfs", "postgres", "ducklake", "iceberg", "delta"):
        con.execute(f"LOAD {ext};")
    endpoint = os.environ["S3_ENDPOINT"].replace("http://", "").replace("https://", "")
    con.execute(
        f"""
        CREATE OR REPLACE SECRET s3_bench (
            TYPE S3,
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
            REGION 'us-east-1',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path',
            USE_SSL false
        );
        """
    )


def ensure_pg_database(dbname: str) -> None:
    dsn = (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname=postgres user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()",
            (dbname,),
        )
        cur.execute(f"DROP DATABASE IF EXISTS {dbname}")
        cur.execute(f"CREATE DATABASE {dbname}")


def run_duckdb_checksum(con: duckdb.DuckDBPyConnection, table_expr: str) -> dict[str, int]:
    row = con.execute(duckdb_checksum_sql(table_expr)).fetchone()
    cols = [
        "row_count",
        "sum_amount_cents",
        "sum_order_id",
        "sum_updated_seq",
        "xor_h0",
        "xor_h1",
        "xor_h2",
        "xor_h3",
    ]
    return dict(zip(cols, [int(v) for v in row]))


def run_ducklake_profile(
    profile_name: str, dbname: str, s3_prefix: str, inlining_limit: int | None
) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    ensure_pg_database(dbname)

    con = duckdb.connect()
    configure_duckdb(con)

    pg_conn_str = (
        f"dbname={dbname} host={os.environ['POSTGRES_HOST']} "
        f"port={os.environ['POSTGRES_PORT']} user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    opts = [
        f"DATA_PATH 's3://{bucket}/{s3_prefix}/'",
        "WRITE_DELETION_VECTORS true",
    ]
    if inlining_limit is not None:
        opts.append(f"DATA_INLINING_ROW_LIMIT {inlining_limit}")

    attach_sql = f"ATTACH 'ducklake:postgres:{pg_conn_str}' AS dl ({', '.join(opts)});"
    con.execute(attach_sql)
    con.execute("USE dl;")

    # Carga inicial preservando 8 arquivos separados (1 INSERT por partição de origem)
    con.execute(
        """
        CREATE TABLE orders (
            order_id BIGINT,
            customer_id BIGINT,
            region VARCHAR,
            status VARCHAR,
            amount_cents BIGINT,
            updated_seq INTEGER,
            payload VARCHAR
        );
        """
    )
    for part in range(8):
        con.execute(
            f"INSERT INTO orders SELECT * FROM read_parquet('s3://{bucket}/pilot/base/part-{part:03d}.parquet');"
        )

    before_inv = inspect_s3_prefix(bucket, s3_prefix)

    # Aplica os 3 lotes CDC em transação ACID por lote (equivalente ao MERGE INTO)
    batch_stats: list[dict[str, Any]] = []
    merge_method = "merge_into"
    for b in range(1, NUM_BATCHES + 1):
        batch_uri = f"s3://{bucket}/pilot/batches/batch_{b}.parquet"
        con.execute(f"CREATE OR REPLACE TEMP TABLE cdc_batch AS SELECT * FROM read_parquet('{batch_uri}');")
        with S3AccountingWindow() as acc:
            t0 = time.perf_counter()
            if merge_method == "merge_into":
                try:
                    con.execute(
                        """
                        MERGE INTO orders AS t
                        USING cdc_batch AS s
                        ON t.order_id = s.order_id
                        WHEN MATCHED AND s.op = 'D' THEN DELETE
                        WHEN MATCHED AND s.op = 'U' THEN UPDATE SET
                            customer_id = s.customer_id,
                            region = s.region,
                            status = s.status,
                            amount_cents = s.amount_cents,
                            updated_seq = s.updated_seq,
                            payload = s.payload
                        WHEN NOT MATCHED AND s.op = 'I' THEN INSERT (
                            order_id, customer_id, region, status, amount_cents, updated_seq, payload
                        ) VALUES (
                            s.order_id, s.customer_id, s.region, s.status, s.amount_cents, s.updated_seq, s.payload
                        );
                        """
                    )
                except Exception as exc:
                    merge_method = f"tx_dml_fallback ({type(exc).__name__}: {str(exc)[:140]})"
                    con.execute("BEGIN TRANSACTION;")
                    con.execute("DELETE FROM orders WHERE order_id IN (SELECT order_id FROM cdc_batch WHERE op = 'D');")
                    con.execute(
                        """
                        UPDATE orders AS o
                        SET customer_id = s.customer_id,
                            region = s.region,
                            status = s.status,
                            amount_cents = s.amount_cents,
                            updated_seq = s.updated_seq,
                            payload = s.payload
                        FROM cdc_batch AS s
                        WHERE o.order_id = s.order_id AND s.op = 'U';
                        """
                    )
                    con.execute(
                        """
                        INSERT INTO orders
                        SELECT order_id, customer_id, region, status, amount_cents, updated_seq, payload
                        FROM cdc_batch WHERE op = 'I';
                        """
                    )
                    con.execute("COMMIT;")
            else:
                con.execute("BEGIN TRANSACTION;")
                con.execute("DELETE FROM orders WHERE order_id IN (SELECT order_id FROM cdc_batch WHERE op = 'D');")
                con.execute(
                    """
                    UPDATE orders AS o
                    SET customer_id = s.customer_id,
                        region = s.region,
                        status = s.status,
                        amount_cents = s.amount_cents,
                        updated_seq = s.updated_seq,
                        payload = s.payload
                    FROM cdc_batch AS s
                    WHERE o.order_id = s.order_id AND s.op = 'U';
                    """
                )
                con.execute(
                    """
                    INSERT INTO orders
                    SELECT order_id, customer_id, region, status, amount_cents, updated_seq, payload
                    FROM cdc_batch WHERE op = 'I';
                    """
                )
                con.execute("COMMIT;")
            elapsed = time.perf_counter() - t0
        batch_stats.append(
            {
                "batch": b,
                "elapsed_s": round(elapsed, 3),
                "s3_accounting": acc.summary,
            }
        )

    after_inv = inspect_s3_prefix(bucket, s3_prefix)

    with S3AccountingWindow() as read_acc:
        t0 = time.perf_counter()
        checksum = run_duckdb_checksum(con, "orders")
        read_s = time.perf_counter() - t0

    con.close()
    return {
        "profile": profile_name,
        "inlining_limit": inlining_limit,
        "merge_method": merge_method,
        "before_s3": before_inv,
        "batches": batch_stats,
        "after_s3": after_inv,
        "duckdb_read_checksum_s": round(read_s, 3),
        "duckdb_read_s3": read_acc.summary,
        "checksum": checksum,
    }


def run_cross_reads(spark_results: dict[str, Any]) -> dict[str, Any]:
    """Gate 5: DuckDB 2.0.1 lendo diretamente as tabelas Spark (Delta CoW/DV e Iceberg v2/v3)."""
    cross: dict[str, Any] = {}
    targets = spark_results["targets"]

    scan_plan = [
        ("delta_cow", f"delta_scan('{targets['delta_cow']['location']}')"),
        ("delta_dv", f"delta_scan('{targets['delta_dv']['location']}')"),
        ("iceberg_v2_mor", f"iceberg_scan('{targets['iceberg_v2_mor']['metadata_location']}')"),
        ("iceberg_v3_dv", f"iceberg_scan('{targets['iceberg_v3_dv']['metadata_location']}')"),
    ]

    for name, expr in scan_plan:
        con = duckdb.connect()
        configure_duckdb(con)
        try:
            with S3AccountingWindow() as acc:
                t0 = time.perf_counter()
                chk = run_duckdb_checksum(con, expr)
                elapsed = time.perf_counter() - t0
            cross[name] = {
                "status": "ok",
                "scan_expr": expr,
                "elapsed_s": round(elapsed, 3),
                "s3_accounting": acc.summary,
                "checksum": chk,
            }
        except Exception as exc:
            cross[name] = {
                "status": "error",
                "scan_expr": expr,
                "error": f"{type(exc).__name__}: {exc}",
            }
        finally:
            con.close()

    return cross


def main() -> None:
    spark_results = json.loads(Path("/results/spike_spark.json").read_text(encoding="utf-8"))

    out = {
        "duckdb_version": duckdb.__version__,
        "gate4_ducklake": {
            "ducklake_puffin_no_inline": run_ducklake_profile(
                "ducklake_puffin_no_inline",
                "ducklake_puffin",
                "pilot/ducklake_puffin",
                inlining_limit=0,
            ),
            "ducklake_default_inline": run_ducklake_profile(
                "ducklake_default_inline",
                "ducklake_inline",
                "pilot/ducklake_inline",
                inlining_limit=10_000,
            ),
        },
        "gate5_cross_reads": run_cross_reads(spark_results),
    }

    Path("/results/spike_ducklake.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
