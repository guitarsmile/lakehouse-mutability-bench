"""Gate 1 (Contrato v1.3): calibração de rede S3 + PG, controle ocioso de WAL e reconciliação exata de 16 MiB."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from pathlib import Path

import numpy as np
import psycopg
from botocore.exceptions import ClientError

from bench.pg_accounting import measure_pg_idle_wal
from bench.s3_accounting import S3AccountingWindow, get_s3_client


def measure_pg_rtt(iters: int) -> dict[str, float]:
    dsn = (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname=postgres user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    samples: list[float] = []
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for _ in range(3):
            cur.execute("SELECT 1")
            cur.fetchone()
        for _ in range(iters):
            t0 = time.perf_counter()
            cur.execute("SELECT 1")
            cur.fetchone()
            samples.append((time.perf_counter() - t0) * 1000.0)
    arr = np.array(samples, dtype=float)
    return {
        "pg_rtt_median_ms": round(float(np.median(arr)), 3),
        "pg_rtt_p25_ms": round(float(np.percentile(arr, 25)), 3),
        "pg_rtt_p75_ms": round(float(np.percentile(arr, 75)), 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True, help="Identificador da calibração")
    parser.add_argument("--iters", type=int, default=30)
    args = parser.parse_args()

    bucket = os.environ["S3_BUCKET"]
    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)

    probe_key = "pilot/probe/ping.txt"
    payload = b"lakehouse-mutability-bench-probe-64bytes-payload-0123456789abcde"
    s3.put_object(Bucket=bucket, Key=probe_key, Body=payload)

    for _ in range(3):
        s3.head_object(Bucket=bucket, Key=probe_key)

    head_ms: list[float] = []
    get_ms: list[float] = []
    put_ms: list[float] = []
    list_ms: list[float] = []

    with S3AccountingWindow() as acc:
        for _ in range(args.iters):
            t0 = time.perf_counter()
            s3.head_object(Bucket=bucket, Key=probe_key)
            head_ms.append((time.perf_counter() - t0) * 1000.0)

        for _ in range(args.iters):
            t0 = time.perf_counter()
            resp = s3.get_object(Bucket=bucket, Key=probe_key)
            _ = resp["Body"].read()
            get_ms.append((time.perf_counter() - t0) * 1000.0)

        for i in range(5):
            t0 = time.perf_counter()
            s3.put_object(Bucket=bucket, Key=f"pilot/probe/p{i}.txt", Body=payload)
            put_ms.append((time.perf_counter() - t0) * 1000.0)

        for _ in range(5):
            t0 = time.perf_counter()
            s3.list_objects_v2(Bucket=bucket, Prefix="pilot/probe/")
            list_ms.append((time.perf_counter() - t0) * 1000.0)

    # Sonda bulk de 16 MiB com reconciliação estrita: chave exata, 1 PUT_OBJECT, 1 GET, bytes e SHA-256 ida-e-volta
    bulk_key = "pilot/probe/bulk16m.bin"
    bulk_payload = b"0123456789abcdef" * (1024 * 1024)  # exatos 16.777.216 bytes
    expected_sha = hashlib.sha256(bulk_payload).hexdigest()

    with S3AccountingWindow(capture_put_uris=True) as bulk_acc:
        t0 = time.perf_counter()
        s3.put_object(Bucket=bucket, Key=bulk_key, Body=bulk_payload)
        bulk_put_ms = (time.perf_counter() - t0) * 1000.0
        t0 = time.perf_counter()
        read_back = s3.get_object(Bucket=bucket, Key=bulk_key)["Body"].read()
        bulk_get_ms = (time.perf_counter() - t0) * 1000.0

    got_sha = hashlib.sha256(read_back).hexdigest()
    expected_uri = f"/{bucket}/{bulk_key}"
    bsum = bulk_acc.summary
    bulk_reconciled = (
        bsum["counts"]["PUT_OBJECT"] == 1
        and bsum["counts"]["GET"] == 1
        and bsum["put_payload_bytes"] == len(bulk_payload)
        and bsum["get_body_bytes"] == len(bulk_payload)
        and bsum.get("put_uris") == [expected_uri]
        and got_sha == expected_sha
        and bsum["http_errors_unexpected"] == 0
        and bsum["parse_errors"] == 0
        and bsum["unknown_length_puts"] == 0
    )

    pg_rtt = measure_pg_rtt(args.iters)
    pg_idle_wal = measure_pg_idle_wal("postgres", duration_s=3.0)

    out = {
        "gate": "gate1_network",
        "label": args.label,
        "iters": args.iters,
        "head_median_ms": round(float(np.median(head_ms)), 3),
        "head_p25_ms": round(float(np.percentile(head_ms, 25)), 3),
        "head_p75_ms": round(float(np.percentile(head_ms, 75)), 3),
        "get_median_ms": round(float(np.median(get_ms)), 3),
        "get_p25_ms": round(float(np.percentile(get_ms, 25)), 3),
        "get_p75_ms": round(float(np.percentile(get_ms, 75)), 3),
        "put_median_ms": round(float(np.median(put_ms)), 3),
        "list_median_ms": round(float(np.median(list_ms)), 3),
        "bulk_16mb_put_ms": round(bulk_put_ms, 2),
        "bulk_16mb_get_ms": round(bulk_get_ms, 2),
        "bulk_16mb_expected_bytes": len(bulk_payload),
        "bulk_16mb_measured_put_bytes": bsum["put_payload_bytes"],
        "bulk_16mb_measured_get_bytes": bsum["get_body_bytes"],
        "bulk_16mb_get_sha256_match": got_sha == expected_sha,
        "bulk_16mb_payload_reconciled": bulk_reconciled,
        "bulk_16mb_s3_accounting": bsum,
        **pg_rtt,
        "pg_idle_wal_control": pg_idle_wal,
        "s3_accounting": acc.summary,
    }
    out_path = Path(f"/results/spike_gate1_{args.label}.json")
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
