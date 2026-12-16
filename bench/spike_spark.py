"""Gates 2 e 3: Delta Lake 4.4.1 (CoW vs. DV) e Apache Iceberg 1.12.0 (v2 vs. v3 Puffin DV)
na mesma JVM Apache Spark 4.0.5."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import psycopg
from pyspark.sql import SparkSession

from bench.s3_accounting import S3AccountingWindow, inspect_s3_prefix

NUM_BATCHES = 3
NUM_BASE_FILES = 8


def build_spark() -> SparkSession:
    bucket = os.environ["S3_BUCKET"]
    s3_endpoint = os.environ["S3_ENDPOINT"]
    s3_key = os.environ["AWS_ACCESS_KEY_ID"]
    s3_secret = os.environ["AWS_SECRET_ACCESS_KEY"]
    pg_host = os.environ["POSTGRES_HOST"]
    pg_port = os.environ["POSTGRES_PORT"]
    pg_user = os.environ["POSTGRES_USER"]
    pg_pass = os.environ["POSTGRES_PASSWORD"]

    return (
        SparkSession.builder.appName("lakehouse-mutability-spike")
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension,"
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "jdbc")
        .config("spark.sql.catalog.iceberg.uri", f"jdbc:postgresql://{pg_host}:{pg_port}/iceberg_catalog")
        .config("spark.sql.catalog.iceberg.jdbc.user", pg_user)
        .config("spark.sql.catalog.iceberg.jdbc.password", pg_pass)
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.sql.catalog.iceberg.s3.access-key-id", s3_key)
        .config("spark.sql.catalog.iceberg.s3.secret-access-key", s3_secret)
        .config("spark.sql.catalog.iceberg.client.region", "us-east-1")
        .config("spark.sql.catalog.iceberg.warehouse", f"s3://{bucket}/pilot/iceberg_warehouse")
        # S3A para Delta e leitura dos arquivos piloto
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", s3_key)
        .config("spark.hadoop.fs.s3a.secret.key", s3_secret)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def spark_checksum(spark: SparkSession, table_ref: str) -> dict[str, int]:
    row = spark.sql(
        f"""
        WITH hashed AS (
            SELECT
                order_id,
                amount_cents,
                updated_seq,
                md5(concat_ws('|',
                    CAST(order_id AS STRING),
                    CAST(customer_id AS STRING),
                    region,
                    status,
                    CAST(amount_cents AS STRING),
                    CAST(updated_seq AS STRING),
                    payload
                )) AS h
            FROM {table_ref}
        )
        SELECT
            COUNT(*) AS row_count,
            CAST(SUM(amount_cents) AS BIGINT) AS sum_amount_cents,
            CAST(SUM(order_id) AS BIGINT) AS sum_order_id,
            CAST(SUM(updated_seq) AS BIGINT) AS sum_updated_seq,
            BIT_XOR(CAST(conv(substr(h, 1, 8), 16, 10) AS BIGINT)) AS xor_h0,
            BIT_XOR(CAST(conv(substr(h, 9, 8), 16, 10) AS BIGINT)) AS xor_h1,
            BIT_XOR(CAST(conv(substr(h, 17, 8), 16, 10) AS BIGINT)) AS xor_h2,
            BIT_XOR(CAST(conv(substr(h, 25, 8), 16, 10) AS BIGINT)) AS xor_h3
        FROM hashed
        """
    ).collect()[0]
    return {k: int(row[k]) for k in row.asDict().keys()}


def run_merges(spark: SparkSession, table_ref: str, bucket: str) -> list[dict[str, Any]]:
    batch_stats: list[dict[str, Any]] = []
    for b in range(1, NUM_BATCHES + 1):
        batch_df = spark.read.parquet(f"s3a://{bucket}/pilot/batches/batch_{b}.parquet")
        batch_df.createOrReplaceTempView("cdc_batch")
        with S3AccountingWindow() as acc:
            t0 = time.perf_counter()
            spark.sql(
                f"""
                MERGE INTO {table_ref} AS t
                USING cdc_batch AS s
                ON t.order_id = s.order_id
                WHEN MATCHED AND s.op = 'D' THEN DELETE
                WHEN MATCHED AND s.op = 'U' THEN UPDATE SET
                    t.customer_id = s.customer_id,
                    t.region = s.region,
                    t.status = s.status,
                    t.amount_cents = s.amount_cents,
                    t.updated_seq = s.updated_seq,
                    t.payload = s.payload
                WHEN NOT MATCHED AND s.op = 'I' THEN INSERT (
                    order_id, customer_id, region, status, amount_cents, updated_seq, payload
                ) VALUES (
                    s.order_id, s.customer_id, s.region, s.status, s.amount_cents, s.updated_seq, s.payload
                )
                """
            )
            elapsed = time.perf_counter() - t0
        batch_stats.append(
            {
                "batch": b,
                "elapsed_s": round(elapsed, 3),
                "s3_accounting": acc.summary,
            }
        )
    return batch_stats


def get_iceberg_metadata_location(namespace: str, table_name: str) -> str:
    dsn = (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname=iceberg_catalog user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT metadata_location FROM iceberg_tables "
            "WHERE table_namespace = %s AND table_name = %s",
            (namespace, table_name),
        )
        row = cur.fetchone()
    if not row:
        raise RuntimeError(f"metadata_location não encontrada para {namespace}.{table_name}")
    return str(row[0])


def main() -> None:
    bucket = os.environ["S3_BUCKET"]
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    results: dict[str, Any] = {
        "spark_version": spark.version,
        "targets": {},
    }

    base_df = spark.read.parquet(f"s3a://{bucket}/pilot/base/").repartition(NUM_BASE_FILES).cache()
    _ = base_df.count()
    base_df.createOrReplaceTempView("pilot_base")

    # ---- GATE 2: Delta CoW vs. Delta DV ----
    for mode_name, dv_flag in (("delta_cow", "false"), ("delta_dv", "true")):
        s3_prefix = f"pilot/{mode_name}"
        table_path = f"s3a://{bucket}/{s3_prefix}"
        tbl_ref = f"delta.`{table_path}`"

        spark.sql(f"DROP TABLE IF EXISTS default.{mode_name}")
        spark.sql(
            f"""
            CREATE TABLE default.{mode_name}
            USING delta
            LOCATION '{table_path}'
            TBLPROPERTIES ('delta.enableDeletionVectors' = '{dv_flag}')
            AS SELECT * FROM pilot_base
            """
        )
        before_inv = inspect_s3_prefix(bucket, s3_prefix)
        batches = run_merges(spark, f"default.{mode_name}", bucket)
        after_inv = inspect_s3_prefix(bucket, s3_prefix)

        with S3AccountingWindow() as read_acc:
            t0 = time.perf_counter()
            checksum = spark_checksum(spark, tbl_ref)
            read_s = time.perf_counter() - t0

        results["targets"][mode_name] = {
            "location": f"s3://{bucket}/{s3_prefix}",
            "before_s3": before_inv,
            "batches": batches,
            "after_s3": after_inv,
            "spark_read_checksum_s": round(read_s, 3),
            "spark_read_s3": read_acc.summary,
            "checksum": checksum,
        }

    # ---- GATE 3: Iceberg v2 Position Deletes vs. Iceberg v3 Puffin DVs ----
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.pilot")
    for mode_name, fmt_ver in (("iceberg_v2_mor", "2"), ("iceberg_v3_dv", "3")):
        full_tbl = f"iceberg.pilot.{mode_name}"
        spark.sql(f"DROP TABLE IF EXISTS {full_tbl} PURGE")
        spark.sql(
            f"""
            CREATE TABLE {full_tbl} (
                order_id BIGINT,
                customer_id BIGINT,
                region STRING,
                status STRING,
                amount_cents BIGINT,
                updated_seq INT,
                payload STRING
            )
            USING iceberg
            TBLPROPERTIES (
                'format-version' = '{fmt_ver}',
                'write.delete.mode' = 'merge-on-read',
                'write.update.mode' = 'merge-on-read',
                'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql(f"INSERT INTO {full_tbl} SELECT * FROM pilot_base")
        s3_prefix = f"pilot/iceberg_warehouse/pilot/{mode_name}"
        before_inv = inspect_s3_prefix(bucket, s3_prefix)
        batches = run_merges(spark, full_tbl, bucket)
        after_inv = inspect_s3_prefix(bucket, s3_prefix)

        with S3AccountingWindow() as read_acc:
            t0 = time.perf_counter()
            checksum = spark_checksum(spark, full_tbl)
            read_s = time.perf_counter() - t0

        meta_loc = get_iceberg_metadata_location("pilot", mode_name)
        results["targets"][mode_name] = {
            "table": full_tbl,
            "format_version": fmt_ver,
            "metadata_location": meta_loc,
            "before_s3": before_inv,
            "batches": batches,
            "after_s3": after_inv,
            "spark_read_checksum_s": round(read_s, 3),
            "spark_read_s3": read_acc.summary,
            "checksum": checksum,
        }

    base_df.unpersist()
    spark.stop()

    out_path = Path("/results/spike_spark.json")
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
