"""Operações DuckLake 1.1 (DuckDB 2.0.1 + PostgreSQL 17.12 + RustFS S3) — Contrato v1.1.

Melhorias v1.1:
- Instrumentação completa do PostgreSQL 17 (WAL bytes, storage de tabelas inlined/catálogo, pg_stat_database).
- Paridade de compactação (target_file_size = 64MB, delete_threshold = 0.0001).
- Separação explícita de bytes vivos (ducklake_list_files) vs. bytes físicos no S3.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import duckdb
import psycopg

from bench.config import DUCKLAKE_TARGETS, ScaleProfile, get_scale
from bench.pg_accounting import PGAccountingWindow
from bench.s3_accounting import S3AccountingWindow, delete_s3_prefix_checked, inspect_s3_prefix


def delete_s3_prefix(bucket: str, prefix: str) -> None:
    delete_s3_prefix_checked(bucket, prefix)


def pg_dbname(run_id: str, target: str) -> str:
    clean = f"dl_{run_id}_{target}".replace("-", "_").lower()
    return clean[:60]


def recreate_pg_database(dbname: str) -> None:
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


def attach_ducklake(
    profile: ScaleProfile, run_id: str, target: str, create_fresh_db: bool = False
) -> tuple[duckdb.DuckDBPyConnection, str, str]:
    bucket = os.environ["S3_BUCKET"]
    s3_prefix = f"runs/{run_id}/{target}"
    dbname = pg_dbname(run_id, target)
    if create_fresh_db:
        recreate_pg_database(dbname)
        delete_s3_prefix(bucket, s3_prefix)

    con = duckdb.connect()
    con.execute("SET memory_limit = '5GB';")
    con.execute("SET threads = 6;")
    for ext in ("httpfs", "postgres", "ducklake"):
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

    pg_conn = (
        f"dbname={dbname} host={os.environ['POSTGRES_HOST']} "
        f"port={os.environ['POSTGRES_PORT']} user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    inlining_limit = 0 if target == "ducklake_puffin" else profile.inlining_limit
    con.execute(
        f"""
        ATTACH 'ducklake:postgres:{pg_conn}' AS dl (
            DATA_PATH 's3://{bucket}/{s3_prefix}/',
            WRITE_DELETION_VECTORS true,
            DATA_INLINING_ROW_LIMIT {inlining_limit}
        );
        """
    )
    con.execute("USE dl;")
    return con, s3_prefix, dbname


def inspect_ducklake_active(
    con: duckdb.DuckDBPyConnection, bucket: str, s3_prefix: str
) -> dict[str, Any]:
    cur = con.execute("SELECT * FROM ducklake_list_files('dl', 'orders')")
    colnames = [d[0].lower() for d in cur.description]
    rows = cur.fetchall()
    data_file_idx = next((i for i, c in enumerate(colnames) if c == "data_file"), 0)
    data_sz_idx = next((i for i, c in enumerate(colnames) if "data_file_size" in c), None)
    del_file_idx = next((i for i, c in enumerate(colnames) if c == "delete_file"), None)
    del_sz_idx = next((i for i, c in enumerate(colnames) if "delete_file_size" in c), None)

    # Deduplica data_file e delete_file (sem dupla contagem)
    seen_data: dict[str, int] = {}
    seen_del: dict[str, int] = {}
    delete_vectors = 0
    base_uri = f"s3://{bucket}/{s3_prefix.strip('/')}"
    for r in rows:
        df = str(r[data_file_idx])
        uri = df if df.startswith("s3://") else f"{base_uri}/{df.lstrip('/')}"
        if uri not in seen_data:
            seen_data[uri] = int(r[data_sz_idx] or 0) if data_sz_idx is not None else 0
        if del_file_idx is not None and r[del_file_idx] is not None:
            delete_vectors += 1
            dlf = str(r[del_file_idx])
            if dlf not in seen_del:
                seen_del[dlf] = int(r[del_sz_idx] or 0) if del_sz_idx is not None else 0

    phys_del_bytes = sum(seen_del.values())
    # Honestidade física (v1.3): ducklake_list_files informa tamanho do arquivo .puffin físico
    # (que pode conter múltiplos snapshots), NÃO o tamanho de cada blob vivo individual.
    return {
        "active_data_files": len(seen_data),
        "active_live_data_bytes": sum(seen_data.values()),
        "active_delete_file_refs": delete_vectors,
        "active_delete_vectors": delete_vectors,
        "active_delete_files": delete_vectors,
        "active_delete_blob_bytes": None,
        "active_delete_blob_bytes_available": False,
        "active_delete_physical_files": len(seen_del),
        "active_delete_physical_bytes": phys_del_bytes,
        "active_data_file_uris": sorted(seen_data.keys()),
    }


def do_init(profile: ScaleProfile, run_id: str, target: str) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    con, s3_prefix, dbname = attach_ducklake(profile, run_id, target, create_fresh_db=True)
    try:
        t0 = time.perf_counter()
        target_mb = max(1, profile.compaction_target_bytes // (1024 * 1024))
        with PGAccountingWindow(dbname) as pg_acc, S3AccountingWindow() as acc:
            con.execute("CALL dl.set_option('parquet_compression', 'zstd');")
            con.execute(f"CALL dl.set_option('parquet_row_group_size', {profile.row_group_size});")
            con.execute("CALL dl.set_option('write_deletion_vectors', true);")
            con.execute(f"CALL dl.set_option('target_file_size', '{target_mb}MB');")
            con.execute(
                """
                CREATE TABLE orders (
                    order_id BIGINT,
                    customer_id BIGINT,
                    merchant_id INTEGER,
                    created_ts BIGINT,
                    updated_ts BIGINT,
                    region VARCHAR,
                    country VARCHAR,
                    currency VARCHAR,
                    status VARCHAR,
                    payment_method VARCHAR,
                    amount_cents BIGINT,
                    updated_seq INTEGER,
                    event_uuid VARCHAR,
                    attributes_json VARCHAR
                );
                """
            )
            for part in range(profile.num_base_files):
                uri = f"s3://{bucket}/datasets/{profile.name}/base/part-{part:03d}.parquet"
                con.execute(f"INSERT INTO orders SELECT * FROM read_parquet('{uri}');")
        elapsed = time.perf_counter() - t0
        active = inspect_ducklake_active(con, bucket, s3_prefix)
    finally:
        con.close()

    inv = inspect_s3_prefix(bucket, s3_prefix)
    return {
        "action": "init",
        "target": target,
        "dbname": dbname,
        "elapsed_s": round(elapsed, 3),
        "s3_accounting": acc.summary,
        "pg_accounting": pg_acc.summary,
        "active_snapshot": active,
        "s3_inventory": inv,
    }


def do_merge(
    profile: ScaleProfile,
    run_id: str,
    target: str,
    batch_suffix: str,
    from_batch: int,
    to_batch: int,
) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    con, s3_prefix, dbname = attach_ducklake(profile, run_id, target, create_fresh_db=False)
    events: list[dict[str, Any]] = []
    try:
        for idx, b in enumerate(range(from_batch, to_batch + 1)):
            batch_uri = f"s3://{bucket}/datasets/{profile.name}/batches_{batch_suffix}/batch_{b:03d}.parquet"
            with PGAccountingWindow(dbname) as pg_acc, S3AccountingWindow() as acc:
                t0 = time.perf_counter()
                con.execute(f"CREATE OR REPLACE TEMP TABLE cdc_batch AS SELECT * FROM read_parquet('{batch_uri}');")
                t_cdc_done = time.perf_counter()
                con.execute("BEGIN TRANSACTION;")
                con.execute("DELETE FROM orders WHERE order_id IN (SELECT order_id FROM cdc_batch WHERE op = 'D');")
                con.execute(
                    """
                    UPDATE orders AS o
                    SET customer_id = s.customer_id,
                        merchant_id = s.merchant_id,
                        created_ts = s.created_ts,
                        updated_ts = s.updated_ts,
                        region = s.region,
                        country = s.country,
                        currency = s.currency,
                        status = s.status,
                        payment_method = s.payment_method,
                        amount_cents = s.amount_cents,
                        updated_seq = s.updated_seq,
                        event_uuid = s.event_uuid,
                        attributes_json = s.attributes_json
                    FROM cdc_batch AS s
                    WHERE o.order_id = s.order_id AND s.op = 'U';
                    """
                )
                con.execute(
                    """
                    INSERT INTO orders
                    SELECT order_id, customer_id, merchant_id, created_ts, updated_ts,
                           region, country, currency, status, payment_method,
                           amount_cents, updated_seq, event_uuid, attributes_json
                    FROM cdc_batch WHERE op = 'I';
                    """
                )
                con.execute("COMMIT;")
                t_end = time.perf_counter()
                elapsed = t_end - t0
                cdc_load_s = t_cdc_done - t0
                dml_tx_s = t_end - t_cdc_done
            events.append(
                {
                    "batch": b,
                    "first_in_session": idx == 0,
                    "elapsed_s": round(elapsed, 3),
                    "cdc_load_s": round(cdc_load_s, 3),
                    "dml_tx_s": round(dml_tx_s, 3),
                    "s3_accounting": acc.summary,
                    "pg_accounting": pg_acc.summary,
                }
            )
        active = inspect_ducklake_active(con, bucket, s3_prefix)
    finally:
        con.close()

    inv = inspect_s3_prefix(bucket, s3_prefix)
    return {
        "action": "merge",
        "target": target,
        "dbname": dbname,
        "from_batch": from_batch,
        "to_batch": to_batch,
        "batches": events,
        "active_snapshot": active,
        "s3_inventory": inv,
    }


def do_compact(profile: ScaleProfile, run_id: str, target: str) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    con, s3_prefix, dbname = attach_ducklake(profile, run_id, target, create_fresh_db=False)
    before_inv = inspect_s3_prefix(bucket, s3_prefix)
    before_active = inspect_ducklake_active(con, bucket, s3_prefix)
    target_mb = max(1, profile.compaction_target_bytes // (1024 * 1024))

    try:
        with PGAccountingWindow(dbname) as pg_acc, S3AccountingWindow() as acc:
            t0 = time.perf_counter()
            con.execute(f"CALL dl.set_option('target_file_size', '{target_mb}MB');")
            if target == "ducklake_inline":
                con.execute("CALL ducklake_flush_inlined_data('dl', schema_name => 'main', table_name => 'orders');")
            con.execute("CALL ducklake_rewrite_data_files('dl', 'orders', delete_threshold => 0.0001);")
            con.execute("CALL ducklake_merge_adjacent_files('dl', 'orders');")
            elapsed = time.perf_counter() - t0
        after_active = inspect_ducklake_active(con, bucket, s3_prefix)
    finally:
        con.close()

    after_inv = inspect_s3_prefix(bucket, s3_prefix)
    return {
        "action": "compact",
        "target": target,
        "dbname": dbname,
        "operation": f"flush_inlined + rewrite_data_files(0.0001) + merge_adjacent_files(target={target_mb}MB)",
        "elapsed_s": round(elapsed, 3),
        "bytes_rewritten_s3": acc.summary["put_payload_bytes"],
        "active_delete_files_before": before_active["active_delete_vectors"],
        "active_delete_files_after": after_active["active_delete_vectors"],
        "active_delete_vectors_before": before_active["active_delete_vectors"],
        "active_delete_vectors_after": after_active["active_delete_vectors"],
        "active_snapshot_before": before_active,
        "active_snapshot_after": after_active,
        "s3_accounting": acc.summary,
        "pg_accounting": pg_acc.summary,
        "before_s3": before_inv,
        "after_s3": after_inv,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", required=True, choices=["dryrun", "full32m", "scale100m"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--target", required=True, choices=DUCKLAKE_TARGETS)
    parser.add_argument("--action", required=True, choices=["init", "merge", "compact"])
    parser.add_argument("--dist", default="uniform", choices=["uniform", "lomax_recency"])
    parser.add_argument("--batch-suffix", default=None)
    parser.add_argument("--from-batch", type=int, default=1)
    parser.add_argument("--to-batch", type=int, default=1)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    profile = get_scale(args.scale)
    if args.action == "init":
        res = do_init(profile, args.run_id, args.target)
    elif args.action == "merge":
        bsuf = args.batch_suffix or args.dist
        res = do_merge(profile, args.run_id, args.target, bsuf, args.from_batch, args.to_batch)
    elif args.action == "compact":
        res = do_compact(profile, args.run_id, args.target)
    else:
        raise ValueError(args.action)

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(res, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
