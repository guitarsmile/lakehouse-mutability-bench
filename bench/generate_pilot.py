"""Gera dataset piloto determinístico (1M linhas em 8 arquivos Parquet + 3 lotes CDC)
e calcula o checksum criptográfico de referência (oráculo independente em DuckDB)."""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from bench.s3_accounting import get_s3_client

SEED = 42
BASE_ROWS = 1_000_000
NUM_BASE_FILES = 8
NUM_BATCHES = 3
UPDATES_PER_BATCH = 3_500
DELETES_PER_BATCH = 1_000
INSERTS_PER_BATCH = 500

REGIONS = np.array(["US-EAST", "US-WEST", "EU-WEST", "AP-SOUTH", "SA-EAST"])
STATUSES = np.array(["CREATED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED"])


def make_payloads(ids: np.ndarray, seq: int) -> list[str]:
    return [f"ord-{int(oid):010d}-seq-{seq:03d}-{'x' * 36}" for oid in ids]


def duckdb_checksum_sql(table_expr: str) -> str:
    """Checksum 128-bit independente de ordem, 100% portável entre Spark SQL e DuckDB SQL."""
    return f"""
    WITH hashed AS (
        SELECT
            order_id,
            amount_cents,
            updated_seq,
            md5(concat_ws('|',
                CAST(order_id AS VARCHAR),
                CAST(customer_id AS VARCHAR),
                region,
                status,
                CAST(amount_cents AS VARCHAR),
                CAST(updated_seq AS VARCHAR),
                payload
            )) AS h
        FROM {table_expr}
    )
    SELECT
        COUNT(*) AS row_count,
        CAST(SUM(amount_cents) AS BIGINT) AS sum_amount_cents,
        CAST(SUM(order_id) AS BIGINT) AS sum_order_id,
        CAST(SUM(updated_seq) AS BIGINT) AS sum_updated_seq,
        BIT_XOR(CAST(('0x' || substr(h, 1, 8)) AS BIGINT)) AS xor_h0,
        BIT_XOR(CAST(('0x' || substr(h, 9, 8)) AS BIGINT)) AS xor_h1,
        BIT_XOR(CAST(('0x' || substr(h, 17, 8)) AS BIGINT)) AS xor_h2,
        BIT_XOR(CAST(('0x' || substr(h, 25, 8)) AS BIGINT)) AS xor_h3
    FROM hashed
    """


def main() -> None:
    t0 = time.perf_counter()
    rng = np.random.default_rng(SEED)
    bucket = os.environ["S3_BUCKET"]
    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)

    rows_per_file = BASE_ROWS // NUM_BASE_FILES
    base_bytes = 0

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        base_dir = tmp / "base"
        batch_dir = tmp / "batches"
        base_dir.mkdir()
        batch_dir.mkdir()

        # 1. Gera 8 arquivos Parquet base (1M linhas)
        for part in range(NUM_BASE_FILES):
            start_id = part * rows_per_file + 1
            order_ids = np.arange(start_id, start_id + rows_per_file, dtype=np.int64)
            customer_ids = rng.integers(1, 100_001, size=rows_per_file, dtype=np.int64)
            regions = REGIONS[rng.integers(0, len(REGIONS), size=rows_per_file)]
            statuses = STATUSES[rng.integers(0, len(STATUSES), size=rows_per_file)]
            amounts = rng.integers(100, 500_001, size=rows_per_file, dtype=np.int64)
            seqs = np.zeros(rows_per_file, dtype=np.int32)
            payloads = make_payloads(order_ids, 0)

            tbl = pa.table(
                {
                    "order_id": pa.array(order_ids, type=pa.int64()),
                    "customer_id": pa.array(customer_ids, type=pa.int64()),
                    "region": pa.array(regions.tolist(), type=pa.string()),
                    "status": pa.array(statuses.tolist(), type=pa.string()),
                    "amount_cents": pa.array(amounts, type=pa.int64()),
                    "updated_seq": pa.array(seqs, type=pa.int32()),
                    "payload": pa.array(payloads, type=pa.string()),
                }
            )
            local_file = base_dir / f"part-{part:03d}.parquet"
            pq.write_table(tbl, local_file, compression="snappy", row_group_size=62_500)
            base_bytes += local_file.stat().st_size
            s3.upload_file(str(local_file), bucket, f"pilot/base/part-{part:03d}.parquet")

        # 2. Gera 3 lotes CDC determinísticos (Uniforme aleatório sobre chaves vivas)
        live_ids = np.arange(1, BASE_ROWS + 1, dtype=np.int64)
        next_new_id = BASE_ROWS + 1

        for b in range(1, NUM_BATCHES + 1):
            pick_n = UPDATES_PER_BATCH + DELETES_PER_BATCH
            picked_idx = rng.choice(len(live_ids), size=pick_n, replace=False)
            picked_ids = live_ids[picked_idx]
            upd_ids = picked_ids[:UPDATES_PER_BATCH]
            del_ids = picked_ids[UPDATES_PER_BATCH:]
            ins_ids = np.arange(next_new_id, next_new_id + INSERTS_PER_BATCH, dtype=np.int64)
            next_new_id += INSERTS_PER_BATCH

            # Atualiza conjunto de chaves vivas para o próximo lote
            mask = np.ones(len(live_ids), dtype=bool)
            mask[picked_idx[UPDATES_PER_BATCH:]] = False
            live_ids = np.concatenate([live_ids[mask], ins_ids])

            all_ids = np.concatenate([upd_ids, del_ids, ins_ids])
            ops = (
                ["U"] * UPDATES_PER_BATCH
                + ["D"] * DELETES_PER_BATCH
                + ["I"] * INSERTS_PER_BATCH
            )
            n_tot = len(all_ids)
            cust = rng.integers(1, 100_001, size=n_tot, dtype=np.int64)
            reg = REGIONS[rng.integers(0, len(REGIONS), size=n_tot)]
            stat = STATUSES[rng.integers(0, len(STATUSES), size=n_tot)]
            amt = rng.integers(100, 500_001, size=n_tot, dtype=np.int64)
            seq = np.full(n_tot, b, dtype=np.int32)
            pay = make_payloads(all_ids, b)

            batch_tbl = pa.table(
                {
                    "op": pa.array(ops, type=pa.string()),
                    "order_id": pa.array(all_ids, type=pa.int64()),
                    "customer_id": pa.array(cust, type=pa.int64()),
                    "region": pa.array(reg.tolist(), type=pa.string()),
                    "status": pa.array(stat.tolist(), type=pa.string()),
                    "amount_cents": pa.array(amt, type=pa.int64()),
                    "updated_seq": pa.array(seq, type=pa.int32()),
                    "payload": pa.array(pay, type=pa.string()),
                }
            )
            local_batch = batch_dir / f"batch_{b}.parquet"
            pq.write_table(batch_tbl, local_batch, compression="snappy")
            s3.upload_file(str(local_batch), bucket, f"pilot/batches/batch_{b}.parquet")

        # 3. Calcula o oráculo de equivalência semântica em DuckDB puro em memória
        con = duckdb.connect()
        con.execute(f"CREATE TABLE oracle AS SELECT * FROM read_parquet('{base_dir}/*.parquet')")
        for b in range(1, NUM_BATCHES + 1):
            bp = batch_dir / f"batch_{b}.parquet"
            con.execute(f"CREATE OR REPLACE TEMP VIEW b AS SELECT * FROM read_parquet('{bp}')")
            con.execute("DELETE FROM oracle WHERE order_id IN (SELECT order_id FROM b WHERE op = 'D')")
            con.execute(
                """
                UPDATE oracle o
                SET customer_id = b.customer_id,
                    region = b.region,
                    status = b.status,
                    amount_cents = b.amount_cents,
                    updated_seq = b.updated_seq,
                    payload = b.payload
                FROM b
                WHERE o.order_id = b.order_id AND b.op = 'U'
                """
            )
            con.execute(
                """
                INSERT INTO oracle
                SELECT order_id, customer_id, region, status, amount_cents, updated_seq, payload
                FROM b WHERE op = 'I'
                """
            )

        row = con.execute(duckdb_checksum_sql("oracle")).fetchone()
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
        oracle_checksum = dict(zip(cols, [int(v) for v in row]))

    meta = {
        "seed": SEED,
        "base_rows": BASE_ROWS,
        "num_base_files": NUM_BASE_FILES,
        "base_parquet_bytes": base_bytes,
        "num_batches": NUM_BATCHES,
        "updates_per_batch": UPDATES_PER_BATCH,
        "deletes_per_batch": DELETES_PER_BATCH,
        "inserts_per_batch": INSERTS_PER_BATCH,
        "generation_s": round(time.perf_counter() - t0, 3),
        "oracle_checksum": oracle_checksum,
    }
    Path("/results/spike_oracle.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
