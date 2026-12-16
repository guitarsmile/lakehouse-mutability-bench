"""Operações Spark 4.0.5 (Contrato v1.1): Delta 4.4.1 (CoW/DV) + Iceberg 1.12.0 (v2/v3 S3FileIO + v3 HadoopFileIO S3A).

Melhorias v1.1:
- Paridade estrita de row groups (6 MiB comprimido ≈ 125k linhas em zstd).
- Compactação igualada (alvo 64 MiB por arquivo, baseada em limiar sem rewrite-all nem dupla reescrita).
- Contagem real de DVs ativos e bytes vivos no snapshot ativo do Delta (_delta_log via DeltaLog API) e Iceberg.
- Alvo controle `iceberg_v3_s3a` (HadoopFileIO sobre s3a://) isolando formato vs. conector.
- Instrumentação PGAccountingWindow para o catálogo JDBC do Iceberg + flag `first_in_jvm`.
- s3a.connection.maximum=32 para evitar 503 em burst no RustFS.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import numpy as np
import psycopg
from pyspark.sql import SparkSession

from bench.config import (
    SPARK_TARGETS,
    TARGET_ROW_GROUP_BYTES,
    ScaleProfile,
    analytical_queries,
    get_scale,
    spark_checksum_sql,
)
from bench.dv_utils import delta_dv_rel_path, summarize_iceberg_delete_descriptors
from bench.pg_accounting import PGAccountingWindow
from bench.s3_accounting import (
    S3AccountingWindow,
    delete_s3_prefix_checked,
    get_s3_client,
    inspect_s3_prefix,
)


def build_spark(profile: ScaleProfile) -> SparkSession:
    bucket = os.environ["S3_BUCKET"]
    s3_endpoint = os.environ["S3_ENDPOINT"]
    s3_key = os.environ["AWS_ACCESS_KEY_ID"]
    s3_secret = os.environ["AWS_SECRET_ACCESS_KEY"]
    pg_host = os.environ["POSTGRES_HOST"]
    pg_port = os.environ["POSTGRES_PORT"]
    pg_user = os.environ["POSTGRES_USER"]
    pg_pass = os.environ["POSTGRES_PASSWORD"]

    return (
        SparkSession.builder.appName(f"lakehouse-bench-v11-{profile.name}")
        .master("local[6]")
        .config("spark.sql.shuffle.partitions", str(min(64, max(8, profile.num_base_files))))
        # Paridade de Parquet (zstd + row group 6 MiB comprimido ≈ 125k linhas)
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.hadoop.parquet.block.size", str(TARGET_ROW_GROUP_BYTES))
        # Alvo proporcional ao arquivo base (evita reescrever arquivos frios saudáveis)
        .config("spark.databricks.delta.optimize.maxFileSize", str(profile.compaction_target_bytes))
        .config("spark.databricks.delta.optimize.minFileSize", str(profile.compaction_min_bytes))
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension,"
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Catálogo Iceberg padrão (S3FileIO nativo)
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
        .config("spark.sql.catalog.iceberg.warehouse", f"s3://{bucket}/runs_iceberg")
        # Catálogo Iceberg controle (HadoopFileIO sobre s3a:// — isola conector vs. formato!)
        .config("spark.sql.catalog.iceberg_s3a", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg_s3a.type", "jdbc")
        .config("spark.sql.catalog.iceberg_s3a.uri", f"jdbc:postgresql://{pg_host}:{pg_port}/iceberg_catalog")
        .config("spark.sql.catalog.iceberg_s3a.jdbc.user", pg_user)
        .config("spark.sql.catalog.iceberg_s3a.jdbc.password", pg_pass)
        .config("spark.sql.catalog.iceberg_s3a.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .config("spark.sql.catalog.iceberg_s3a.warehouse", f"s3a://{bucket}/runs_iceberg_s3a")
        # S3A com tuning de produção e teto seguro de conexões (evita 503 no RustFS)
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
        .config("spark.hadoop.fs.s3a.experimental.input.fadvise", "random")
        .config("spark.hadoop.fs.s3a.directory.marker.retention", "keep")
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.readahead.range", "1M")
        .config("spark.hadoop.fs.s3a.connection.maximum", "32")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def delete_s3_prefix(bucket: str, prefix: str) -> None:
    delete_s3_prefix_checked(bucket, prefix)


def target_identifiers(run_id: str, target: str, bucket: str) -> dict[str, str]:
    safe_ns = run_id.replace("-", "_")
    if target.startswith("delta_"):
        s3_prefix = f"runs/{run_id}/{target}"
        return {
            "kind": "delta",
            "s3_prefix": s3_prefix,
            "s3_uri": f"s3://{bucket}/{s3_prefix}",
            "s3a_uri": f"s3a://{bucket}/{s3_prefix}",
            "table_ref": f"delta.`s3a://{bucket}/{s3_prefix}`",
        }
    if target == "iceberg_v3_s3a":
        return {
            "kind": "iceberg",
            "catalog": "iceberg_s3a",
            "namespace": safe_ns,
            "table_name": target,
            "s3_prefix": f"runs_iceberg_s3a/{safe_ns}/{target}",
            "table_ref": f"iceberg_s3a.{safe_ns}.{target}",
        }
    return {
        "kind": "iceberg",
        "catalog": "iceberg",
        "namespace": safe_ns,
        "table_name": target,
        "s3_prefix": f"runs_iceberg/{safe_ns}/{target}",
        "table_ref": f"iceberg.{safe_ns}.{target}",
    }


def get_iceberg_metadata_location(
    namespace: str, table_name: str, catalog_name: str = "iceberg"
) -> tuple[str, float]:
    """Consulta ponteiro metadata_location no PostgreSQL e retorna (uri_s3, lookup_ms)."""
    dsn = (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname=iceberg_catalog user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    t0 = time.perf_counter()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT metadata_location FROM iceberg_tables "
            "WHERE catalog_name = %s AND table_namespace = %s AND table_name = %s",
            (catalog_name, namespace, table_name),
        )
        row = cur.fetchone()
    lookup_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    if not row:
        raise RuntimeError(f"metadata_location não encontrada para {catalog_name}.{namespace}.{table_name}")
    return str(row[0]).replace("s3a://", "s3://"), lookup_ms


def inspect_active_snapshot(
    spark: SparkSession,
    ids: dict[str, str],
    bucket: str,
    target: str,
    s3_key_sizes: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Extrai bytes vivos e grandezas distintas de deleções ativas (Contrato v1.3, sem dupla contagem)."""
    if ids["kind"] == "delta":
        from pyspark.sql import DataFrame

        jsnap = spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTableWithSnapshot(
            spark._jsparkSession, ids["s3a_uri"]
        )._2()
        add_df = DataFrame(jsnap.allFiles().toDF(), spark)
        row = add_df.selectExpr(
            "COUNT(*) AS active_data_files",
            "COALESCE(SUM(size), 0) AS active_live_data_bytes",
            "SUM(CASE WHEN deletionVector IS NOT NULL THEN 1 ELSE 0 END) AS active_delete_vectors",
            "COALESCE(SUM(CASE WHEN deletionVector IS NOT NULL THEN deletionVector.cardinality ELSE 0 END), 0) AS active_deleted_rows",
            "COALESCE(SUM(CASE WHEN deletionVector IS NOT NULL THEN deletionVector.sizeInBytes ELSE 0 END), 0) AS active_delete_blob_bytes",
        ).collect()[0]

        base_uri = ids["s3_uri"].rstrip("/")
        active_uris = sorted(
            f"{base_uri}/{str(r['path']).lstrip('/')}"
            if not str(r["path"]).startswith(("s3://", "s3a://"))
            else str(r["path"]).replace("s3a://", "s3://")
            for r in add_df.select("path").collect()
        )

        dv_rows = add_df.selectExpr(
            "deletionVector.storageType AS st",
            "deletionVector.pathOrInlineDv AS p",
            "deletionVector.offset AS off",
            "deletionVector.sizeInBytes AS sz",
            "deletionVector.cardinality AS card",
        ).where("deletionVector IS NOT NULL").collect()

        # Separa estritamente bytes inline (no _delta_log) de arquivos físicos externos `.bin`
        distinct_ext_refs: set[tuple[str, str]] = set()  # (target_bucket, key)
        inline_bytes = 0
        external_blob_bytes = 0
        dv_sample: list[dict[str, Any]] = []
        prefix_clean = ids["s3_prefix"].strip("/")

        for r in dv_rows:
            st = str(r["st"] or "")
            p_raw = str(r["p"] or "")
            sz_i = int(r["sz"] or 0)
            rel = delta_dv_rel_path(st, p_raw)
            if st == "i":
                inline_bytes += sz_i
            elif rel:
                external_blob_bytes += sz_i
                if rel.startswith(("s3://", "s3a://")):
                    _, _, rest = rel.partition("://")
                    bkt, _, key = rest.partition("/")
                    distinct_ext_refs.add((bkt, key.lstrip("/")))
                else:
                    distinct_ext_refs.add((bucket, f"{prefix_clean}/{rel.lstrip('/')}"))
            if len(dv_sample) < 5:
                dv_sample.append(
                    {
                        "storage_type": st,
                        "rel_path": rel,
                        "offset": int(r["off"]) if r["off"] is not None else None,
                        "blob_size_bytes": sz_i,
                        "cardinality": int(r["card"] or 0),
                    }
                )

        phys_bin_bytes = 0
        unresolved_files = 0
        if distinct_ext_refs:
            key_sizes = dict(s3_key_sizes or {})
            s3 = get_s3_client()
            for bkt, key in distinct_ext_refs:
                if bkt == bucket and key in key_sizes:
                    phys_bin_bytes += key_sizes[key]
                else:
                    try:
                        head = s3.head_object(Bucket=bkt, Key=key)
                        phys_bin_bytes += int(head["ContentLength"])
                    except Exception:
                        unresolved_files += 1

        return {
            "snapshot_version": int(jsnap.version()),
            "active_data_files": int(row["active_data_files"]),
            "active_live_data_bytes": int(row["active_live_data_bytes"]),
            "active_delete_vectors": int(row["active_delete_vectors"]),
            "active_delete_files": int(row["active_delete_vectors"]),
            "active_deleted_rows": int(row["active_deleted_rows"]),
            "active_delete_blob_bytes": int(row["active_delete_blob_bytes"]),
            "active_delete_blob_bytes_available": True,
            "active_delete_inline_bytes": int(inline_bytes),
            "active_delete_external_blob_bytes": int(external_blob_bytes),
            "active_delete_physical_files": len(distinct_ext_refs),
            "active_delete_physical_bytes": int(phys_bin_bytes),
            "unresolved_delete_files": unresolved_files,
            "delete_vector_sample": dv_sample,
            "active_data_file_uris": active_uris,
        }

    # Iceberg metadata tables (.data_files e .delete_files) com validação rigorosa v2 vs. v3
    df_row = spark.sql(
        f"SELECT COUNT(*) AS cnt, COALESCE(SUM(file_size_in_bytes), 0) AS sz "
        f"FROM {ids['table_ref']}.data_files"
    ).collect()[0]

    del_df = spark.table(f"{ids['table_ref']}.delete_files")
    has_content_sz = "content_size_in_bytes" in del_df.columns
    has_content_off = "content_offset" in del_df.columns
    off_col = "content_offset" if has_content_off else "CAST(NULL AS BIGINT) AS content_offset"
    csz_col = "content_size_in_bytes" if has_content_sz else "CAST(NULL AS BIGINT) AS content_size_in_bytes"

    del_rows_raw = spark.sql(
        f"""
        SELECT file_path, {off_col}, {csz_col}, file_size_in_bytes, record_count
        FROM {ids['table_ref']}.delete_files
        ORDER BY file_path, content_offset
        """
    ).collect()
    del_rows = [
        {
            "file_path": r["file_path"],
            "content_offset": r["content_offset"],
            "content_size_in_bytes": r["content_size_in_bytes"],
            "file_size_in_bytes": r["file_size_in_bytes"],
            "record_count": r["record_count"],
        }
        for r in del_rows_raw
    ]
    fmt_ver = 2 if target == "iceberg_v2_mor" else 3
    del_summary = summarize_iceberg_delete_descriptors(
        del_rows, format_version=fmt_ver, s3_key_sizes=s3_key_sizes
    )

    active_uris = sorted(
        str(r["file_path"]).replace("s3a://", "s3://")
        for r in spark.sql(f"SELECT file_path FROM {ids['table_ref']}.data_files").collect()
    )
    return {
        "active_data_files": int(df_row["cnt"]),
        "active_live_data_bytes": int(df_row["sz"]),
        **del_summary,
        "active_data_file_uris": active_uris,
    }


def run_spark_checksum(spark: SparkSession, table_ref: str) -> dict[str, int]:
    row = spark.sql(spark_checksum_sql(table_ref)).collect()[0]
    return {k: int(row[k]) for k in row.asDict().keys()}


def do_init(spark: SparkSession, profile: ScaleProfile, run_id: str, target: str) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    ids = target_identifiers(run_id, target, bucket)

    base_df = (
        spark.read.parquet(f"s3a://{bucket}/datasets/{profile.name}/base/")
        .repartitionByRange(profile.num_base_files, "order_id")
        .sortWithinPartitions("order_id")
    )
    base_df.createOrReplaceTempView("base_ordered")

    t0 = time.perf_counter()
    pg_summary: dict[str, Any] | None = None
    if ids["kind"] == "delta":
        delete_s3_prefix(bucket, ids["s3_prefix"])
        dv_flag = "true" if target == "delta_dv" else "false"
        with S3AccountingWindow() as acc:
            (
                base_df.write.format("delta")
                .mode("overwrite")
                .option("compression", "zstd")
                .save(ids["s3a_uri"])
            )
            spark.sql(
                f"ALTER TABLE {ids['table_ref']} SET TBLPROPERTIES ("
                f"'delta.enableDeletionVectors' = '{dv_flag}')"
            )
        meta_loc = ids["s3_uri"]
        pg_lookup_ms = 0.0
    else:
        fmt_ver = "2" if target == "iceberg_v2_mor" else "3"
        cat = ids["catalog"]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.{ids['namespace']}")
        spark.sql(f"DROP TABLE IF EXISTS {ids['table_ref']} PURGE")
        delete_s3_prefix(bucket, ids["s3_prefix"])
        with PGAccountingWindow("iceberg_catalog") as pg_acc, S3AccountingWindow() as acc:
            spark.sql(
                f"""
                CREATE TABLE {ids['table_ref']} (
                    order_id BIGINT,
                    customer_id BIGINT,
                    merchant_id INT,
                    created_ts BIGINT,
                    updated_ts BIGINT,
                    region STRING,
                    country STRING,
                    currency STRING,
                    status STRING,
                    payment_method STRING,
                    amount_cents BIGINT,
                    updated_seq INT,
                    event_uuid STRING,
                    attributes_json STRING
                )
                USING iceberg
                TBLPROPERTIES (
                    'format-version' = '{fmt_ver}',
                    'write.format.default' = 'parquet',
                    'write.parquet.compression-codec' = 'zstd',
                    'write.parquet.row-group-size-bytes' = '{TARGET_ROW_GROUP_BYTES}',
                    'write.target-file-size-bytes' = '{profile.compaction_target_bytes}',
                    'write.delete.mode' = 'merge-on-read',
                    'write.update.mode' = 'merge-on-read',
                    'write.merge.mode' = 'merge-on-read'
                )
                """
            )
            spark.sql(f"INSERT INTO {ids['table_ref']} SELECT * FROM base_ordered")
        pg_summary = pg_acc.summary
        meta_loc, pg_lookup_ms = get_iceberg_metadata_location(ids["namespace"], ids["table_name"], cat)

    elapsed = time.perf_counter() - t0
    inv = inspect_s3_prefix(bucket, ids["s3_prefix"], include_key_sizes=True)
    key_sizes = inv.pop("key_sizes", {})
    active = inspect_active_snapshot(spark, ids, bucket, target, s3_key_sizes=key_sizes)
    return {
        "action": "init",
        "target": target,
        "elapsed_s": round(elapsed, 3),
        "metadata_location": meta_loc,
        "iceberg_pg_lookup_ms": pg_lookup_ms,
        "s3_accounting": acc.summary,
        "pg_accounting": pg_summary,
        "active_snapshot": active,
        "s3_inventory": inv,
    }


def do_merge(
    spark: SparkSession,
    profile: ScaleProfile,
    run_id: str,
    target: str,
    batch_suffix: str,
    from_batch: int,
    to_batch: int,
) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    ids = target_identifiers(run_id, target, bucket)
    events: list[dict[str, Any]] = []

    for idx, b in enumerate(range(from_batch, to_batch + 1)):
        batch_uri = f"s3a://{bucket}/datasets/{profile.name}/batches_{batch_suffix}/batch_{b:03d}.parquet"
        spark.read.parquet(batch_uri).createOrReplaceTempView("cdc_batch")

        pg_acc_ctx = PGAccountingWindow("iceberg_catalog") if ids["kind"] == "iceberg" else None
        if pg_acc_ctx is not None:
            pg_acc_ctx.__enter__()
        try:
            with S3AccountingWindow() as acc:
                t0 = time.perf_counter()
                spark.sql(
                    f"""
                    MERGE INTO {ids['table_ref']} AS t
                    USING cdc_batch AS s
                    ON t.order_id = s.order_id
                    WHEN MATCHED AND s.op = 'D' THEN DELETE
                    WHEN MATCHED AND s.op = 'U' THEN UPDATE SET
                        t.customer_id = s.customer_id,
                        t.merchant_id = s.merchant_id,
                        t.created_ts = s.created_ts,
                        t.updated_ts = s.updated_ts,
                        t.region = s.region,
                        t.country = s.country,
                        t.currency = s.currency,
                        t.status = s.status,
                        t.payment_method = s.payment_method,
                        t.amount_cents = s.amount_cents,
                        t.updated_seq = s.updated_seq,
                        t.event_uuid = s.event_uuid,
                        t.attributes_json = s.attributes_json
                    WHEN NOT MATCHED AND s.op = 'I' THEN INSERT (
                        order_id, customer_id, merchant_id, created_ts, updated_ts,
                        region, country, currency, status, payment_method,
                        amount_cents, updated_seq, event_uuid, attributes_json
                    ) VALUES (
                        s.order_id, s.customer_id, s.merchant_id, s.created_ts, s.updated_ts,
                        s.region, s.country, s.currency, s.status, s.payment_method,
                        s.amount_cents, s.updated_seq, s.event_uuid, s.attributes_json
                    )
                    """
                )
                elapsed = time.perf_counter() - t0
        finally:
            if pg_acc_ctx is not None:
                pg_acc_ctx.__exit__(None, None, None)

        vacuumed = False
        vacuum_s = 0.0
        vacuum_s3: dict[str, Any] | None = None
        # Higiene de disco APENAS no Delta CoW, agora com janela S3 própria (`cow_vacuum_s3`) para custo completo!
        if target == "delta_cow" and profile.cow_vacuum_interval > 0 and (b % profile.cow_vacuum_interval == 0):
            with S3AccountingWindow() as vac_acc:
                tv = time.perf_counter()
                spark.sql(f"VACUUM {ids['table_ref']} RETAIN 0 HOURS")
                vacuum_s = round(time.perf_counter() - tv, 3)
            vacuum_s3 = vac_acc.summary
            vacuumed = True

        events.append(
            {
                "batch": b,
                "first_in_jvm": idx == 0,
                "elapsed_s": round(elapsed, 3),
                "s3_accounting": acc.summary,
                "pg_accounting": pg_acc_ctx.summary if pg_acc_ctx is not None else None,
                "cow_vacuumed": vacuumed,
                "cow_vacuum_s": vacuum_s,
                "cow_vacuum_s3": vacuum_s3,
            }
        )

    if ids["kind"] == "delta":
        meta_loc, pg_lookup_ms = ids["s3_uri"], 0.0
    else:
        meta_loc, pg_lookup_ms = get_iceberg_metadata_location(ids["namespace"], ids["table_name"], ids["catalog"])
    inv = inspect_s3_prefix(bucket, ids["s3_prefix"], include_key_sizes=True)
    key_sizes = inv.pop("key_sizes", {})
    active = inspect_active_snapshot(spark, ids, bucket, target, s3_key_sizes=key_sizes)
    return {
        "action": "merge",
        "target": target,
        "from_batch": from_batch,
        "to_batch": to_batch,
        "metadata_location": meta_loc,
        "iceberg_pg_lookup_ms": pg_lookup_ms,
        "batches": events,
        "active_snapshot": active,
        "s3_inventory": inv,
    }


def do_read(
    spark: SparkSession,
    profile: ScaleProfile,
    run_id: str,
    target: str,
    reps: int,
    with_checksum: bool,
) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    ids = target_identifiers(run_id, target, bucket)
    queries = analytical_queries(ids["table_ref"], profile)

    query_metrics: dict[str, Any] = {}
    for qname, sql in queries.items():
        cold_ms = 0.0
        cold_s3: dict[str, Any] = {}
        warm_ms_list: list[float] = []
        warm_s3_reps: list[dict[str, Any]] = []
        warm_s3_last: dict[str, Any] = {}
        sample_rows: list[list[Any]] = []

        for r in range(reps + 1):
            with S3AccountingWindow() as acc:
                t0 = time.perf_counter()
                rows = spark.sql(sql).collect()
                dt_ms = (time.perf_counter() - t0) * 1000.0
            if r == 0:
                cold_ms = round(dt_ms, 2)
                cold_s3 = acc.summary
                sample_rows = [list(row) for row in rows]
            else:
                warm_ms_list.append(round(dt_ms, 2))
                warm_s3_last = acc.summary
                warm_s3_reps.append(acc.summary)

        arr = np.array(warm_ms_list, dtype=float)
        p25 = float(np.percentile(arr, 25))
        p75 = float(np.percentile(arr, 75))
        query_metrics[qname] = {
            "cold_ms": cold_ms,
            "cold_s3": cold_s3,
            "warm_median_ms": round(float(np.median(arr)), 2),
            "warm_p25_ms": round(p25, 2),
            "warm_p75_ms": round(p75, 2),
            "warm_iqr_ms": round(p75 - p25, 2),
            "warm_raw_ms": warm_ms_list,
            "warm_s3_last": warm_s3_last,
            "warm_s3_reps": warm_s3_reps,
            "result_rows": sample_rows,
        }

    out: dict[str, Any] = {
        "action": "spark_read",
        "target": target,
        "queries": query_metrics,
    }
    if with_checksum:
        out["checksum"] = run_spark_checksum(spark, ids["table_ref"])
    return out


def do_compact(spark: SparkSession, profile: ScaleProfile, run_id: str, target: str) -> dict[str, Any]:
    """Compactação igualada (v1.1): alvo 64 MiB e política por limiar (sem rewrite-all nem dupla reescrita)."""
    bucket = os.environ["S3_BUCKET"]
    ids = target_identifiers(run_id, target, bucket)
    before_inv = inspect_s3_prefix(bucket, ids["s3_prefix"], include_key_sizes=True)
    before_ks = before_inv.pop("key_sizes", {})
    before_active = inspect_active_snapshot(spark, ids, bucket, target, s3_key_sizes=before_ks)

    pg_acc_ctx = PGAccountingWindow("iceberg_catalog") if ids["kind"] == "iceberg" else None
    if pg_acc_ctx is not None:
        pg_acc_ctx.__enter__()
    try:
        with S3AccountingWindow() as acc:
            t0 = time.perf_counter()
            if target == "delta_cow":
                spark.sql(f"OPTIMIZE {ids['table_ref']}")
                op_desc = (
                    f"OPTIMIZE (minFileSize={profile.compaction_min_bytes}, "
                    f"maxFileSize={profile.compaction_target_bytes})"
                )
            elif target == "delta_dv":
                # Passada única: REORG PURGE reescreve apenas arquivos com DVs (sem reescrever a tabela duas vezes!)
                spark.sql(f"REORG TABLE {ids['table_ref']} APPLY (PURGE)")
                op_desc = f"REORG APPLY (PURGE) (maxFileSize={profile.compaction_target_bytes})"
            else:
                # Iceberg v2/v3: política por limiar (arquivos frios > min_bytes e 0 deletes ficam intocados!)
                cat = ids["catalog"]
                spark.sql(
                    f"""
                    CALL {cat}.system.rewrite_data_files(
                        table => '{ids['namespace']}.{ids['table_name']}',
                        options => map(
                            'delete-file-threshold', '1',
                            'min-input-files', '2',
                            'min-file-size-bytes', '{profile.compaction_min_bytes}',
                            'target-file-size-bytes', '{profile.compaction_target_bytes}',
                            'remove-dangling-deletes', 'true'
                        )
                    )
                    """
                )
                op_desc = (
                    f"rewrite_data_files(threshold=1, min={profile.compaction_min_bytes}, "
                    f"target={profile.compaction_target_bytes}, remove-dangling-deletes=true)"
                )
            elapsed = time.perf_counter() - t0
    finally:
        if pg_acc_ctx is not None:
            pg_acc_ctx.__exit__(None, None, None)

    if ids["kind"] == "delta":
        meta_loc, pg_lookup_ms = ids["s3_uri"], 0.0
    else:
        meta_loc, pg_lookup_ms = get_iceberg_metadata_location(ids["namespace"], ids["table_name"], ids["catalog"])
    after_inv = inspect_s3_prefix(bucket, ids["s3_prefix"], include_key_sizes=True)
    after_ks = after_inv.pop("key_sizes", {})
    after_active = inspect_active_snapshot(spark, ids, bucket, target, s3_key_sizes=after_ks)

    return {
        "action": "compact",
        "target": target,
        "operation": op_desc,
        "elapsed_s": round(elapsed, 3),
        "metadata_location": meta_loc,
        "iceberg_pg_lookup_ms": pg_lookup_ms,
        "bytes_rewritten_s3": acc.summary["put_payload_bytes"],
        "active_delete_files_before": before_active["active_delete_vectors"],
        "active_delete_files_after": after_active["active_delete_vectors"],
        "active_delete_vectors_before": before_active["active_delete_vectors"],
        "active_delete_vectors_after": after_active["active_delete_vectors"],
        "active_snapshot_before": before_active,
        "active_snapshot_after": after_active,
        "s3_accounting": acc.summary,
        "pg_accounting": pg_acc_ctx.summary if pg_acc_ctx is not None else None,
        "before_s3": before_inv,
        "after_s3": after_inv,
    }


def do_dump_conf(spark: SparkSession) -> dict[str, Any]:
    items = sorted(spark.sparkContext.getConf().getAll())
    safe = {
        k: ("<REDACTED>" if any(s in k.lower() for s in ("secret", "password", "key")) else v)
        for k, v in items
    }
    return {"spark_version": spark.version, "spark_conf": safe}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", required=True, choices=["dryrun", "full32m", "scale100m"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--target", required=True, choices=SPARK_TARGETS)
    parser.add_argument("--action", required=True, choices=["init", "merge", "read", "compact", "dump_conf"])
    parser.add_argument("--dist", default="uniform", choices=["uniform", "lomax_recency"])
    parser.add_argument("--batch-suffix", default=None)
    parser.add_argument("--from-batch", type=int, default=1)
    parser.add_argument("--to-batch", type=int, default=1)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--with-checksum", action="store_true")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    profile = get_scale(args.scale)
    spark = build_spark(profile)
    spark.sparkContext.setLogLevel("ERROR")

    try:
        if args.action == "init":
            res = do_init(spark, profile, args.run_id, args.target)
        elif args.action == "merge":
            bsuf = args.batch_suffix or args.dist
            res = do_merge(spark, profile, args.run_id, args.target, bsuf, args.from_batch, args.to_batch)
        elif args.action == "read":
            res = do_read(spark, profile, args.run_id, args.target, args.reps, args.with_checksum)
        elif args.action == "compact":
            res = do_compact(spark, profile, args.run_id, args.target)
        elif args.action == "dump_conf":
            res = do_dump_conf(spark)
        else:
            raise ValueError(args.action)
    finally:
        spark.stop()

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(res, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
