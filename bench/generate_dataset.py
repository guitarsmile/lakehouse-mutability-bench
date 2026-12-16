"""Gerador determinístico de dataset realista (14 colunas, alta entropia, zstd),
lotes CDC (`uniform` vs. `lomax_recency` com --seed-offset opcional para réplicas)
e oráculo relacional independente com manifesto SHA-256 de conteúdo (Contrato v1.3)."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from bench.config import (
    CONTRACT_VERSION,
    COUNTRIES,
    CURRENCIES,
    PAYMENTS,
    REGIONS,
    SEED,
    SOURCES,
    STATUSES,
    VALID_DISTS,
    ScaleProfile,
    analytical_queries,
    duckdb_checksum_sql,
    get_scale,
)
from bench.s3_accounting import get_s3_client
from bench.sampling import expected_files_hit_generalized, sample_positions_without_replacement

BASE_EPOCH_US = 1_735_689_600_000_000  # 2025-01-01T00:00:00Z em microssegundos


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def batch_suffix(dist: str, seed_offset: int) -> str:
    return dist if seed_offset == 0 else f"{dist}_s{seed_offset}"


def make_high_entropy_strings(rng: np.random.Generator, n: int) -> tuple[list[str], list[str]]:
    uuid_hex = rng.bytes(16 * n).hex()
    uuids = [
        f"{uuid_hex[i:i+8]}-{uuid_hex[i+8:i+12]}-{uuid_hex[i+12:i+16]}-{uuid_hex[i+16:i+20]}-{uuid_hex[i+20:i+32]}"
        for i in range(0, 32 * n, 32)
    ]
    trace_hex = rng.bytes(6 * n).hex()
    srcs = rng.integers(0, len(SOURCES), size=n)
    risks = rng.integers(0, 100, size=n)
    attrs = [
        f'{{"src":"{SOURCES[srcs[k]]}","risk":{int(risks[k])},"trace":"{trace_hex[k*12:(k+1)*12]}"}}'
        for k in range(n)
    ]
    return uuids, attrs


def build_arrow_rows(
    rng: np.random.Generator,
    order_ids: np.ndarray,
    updated_seq: int,
    base_rows: int,
    ops: list[str] | None = None,
) -> pa.Table:
    n = len(order_ids)
    customer_ids = rng.integers(1, max(10_000, base_rows // 10) + 1, size=n, dtype=np.int64)
    merchant_ids = rng.integers(1, 5_001, size=n, dtype=np.int32)
    created_ts = BASE_EPOCH_US + order_ids * 1_000_000
    updated_ts = created_ts + np.int64(updated_seq) * 3_600_000_000
    regions = np.array(REGIONS)[rng.integers(0, len(REGIONS), size=n)]
    countries = np.array(COUNTRIES)[rng.integers(0, len(COUNTRIES), size=n)]
    currencies = np.array(CURRENCIES)[rng.integers(0, len(CURRENCIES), size=n)]
    statuses = np.array(STATUSES)[rng.integers(0, len(STATUSES), size=n)]
    payments = np.array(PAYMENTS)[rng.integers(0, len(PAYMENTS), size=n)]
    amounts = rng.integers(100, 500_001, size=n, dtype=np.int64)
    seqs = np.full(n, updated_seq, dtype=np.int32)
    uuids, attrs = make_high_entropy_strings(rng, n)

    cols: dict[str, pa.Array] = {}
    if ops is not None:
        cols["op"] = pa.array(ops, type=pa.string())
    cols.update(
        {
            "order_id": pa.array(order_ids, type=pa.int64()),
            "customer_id": pa.array(customer_ids, type=pa.int64()),
            "merchant_id": pa.array(merchant_ids, type=pa.int32()),
            "created_ts": pa.array(created_ts, type=pa.int64()),
            "updated_ts": pa.array(updated_ts, type=pa.int64()),
            "region": pa.array(regions.tolist(), type=pa.string()),
            "country": pa.array(countries.tolist(), type=pa.string()),
            "currency": pa.array(currencies.tolist(), type=pa.string()),
            "status": pa.array(statuses.tolist(), type=pa.string()),
            "payment_method": pa.array(payments.tolist(), type=pa.string()),
            "amount_cents": pa.array(amounts, type=pa.int64()),
            "updated_seq": pa.array(seqs, type=pa.int32()),
            "event_uuid": pa.array(uuids, type=pa.string()),
            "attributes_json": pa.array(attrs, type=pa.string()),
        }
    )
    return pa.table(cols)


def eval_oracle_checkpoint(
    con: duckdb.DuckDBPyConnection, profile: ScaleProfile, base_glob: str, batch_glob: str, cp: int
) -> dict[str, Any]:
    if cp == 0:
        con.execute(f"CREATE OR REPLACE TEMP VIEW oracle AS SELECT * FROM read_parquet('{base_glob}')")
    else:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW latest_cdc AS
            SELECT * EXCLUDE (rn)
            FROM (
                SELECT *,
                       ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_seq DESC) AS rn
                FROM read_parquet('{batch_glob}')
                WHERE updated_seq <= {cp}
            )
            WHERE rn = 1
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW oracle AS
            SELECT b.*
            FROM read_parquet('{base_glob}') b
            ANTI JOIN latest_cdc c ON b.order_id = c.order_id
            UNION ALL
            SELECT c.* EXCLUDE (op)
            FROM latest_cdc c
            WHERE c.op <> 'D'
            """
        )

    cols = [
        "row_count",
        "sum_amount_cents",
        "sum_order_id",
        "sum_updated_seq",
        "sum_h0",
        "sum_h1",
        "sum_h2",
        "sum_h3",
    ]
    chk_row = con.execute(duckdb_checksum_sql("oracle")).fetchone()
    checksum = dict(zip(cols, [int(v) for v in chk_row]))

    q_results: dict[str, list[list[Any]]] = {}
    for qname, sql in analytical_queries("oracle", profile).items():
        rows = con.execute(sql).fetchall()
        q_results[qname] = [list(r) for r in rows]

    q2_rows = sum(int(r[2]) for r in q_results["q2_recent_range_agg"])
    return {
        "checksum": checksum,
        "q2_rows_selected": q2_rows,
        "q2_selectivity_frac": round(q2_rows / max(1, checksum["row_count"]), 6),
        "queries": q_results,
    }


def _hash_manifest(entries: list[tuple[str, int, str]]) -> str:
    h = hashlib.sha256()
    for key, sz, fsha in sorted(entries):
        h.update(f"{key}:{sz}:{fsha}\n".encode("utf-8"))
    return h.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", required=True, choices=["dryrun", "full32m", "scale100m"])
    parser.add_argument("--dist", required=True, choices=VALID_DISTS)
    parser.add_argument("--seed-offset", type=int, default=0)
    parser.add_argument("--skip-base-if-exists", action="store_true")
    args = parser.parse_args()

    profile = get_scale(args.scale)
    t0 = time.perf_counter()
    bucket = os.environ["S3_BUCKET"]
    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)

    dsuf = batch_suffix(args.dist, args.seed_offset)
    base_prefix = f"datasets/{profile.name}/base"
    batch_prefix = f"datasets/{profile.name}/batches_{dsuf}"

    existing_base = s3.list_objects_v2(Bucket=bucket, Prefix=f"{base_prefix}/").get("Contents", [])
    need_base = not (args.skip_base_if_exists and len(existing_base) == profile.num_base_files)

    rng_base = np.random.default_rng(SEED)
    base_bytes = 0
    file_sizes: list[int] = []
    base_manifest_entries: list[tuple[str, int, str]] = []
    batch_manifest_entries: list[tuple[str, int, str]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        base_dir = tmp / "base"
        batch_dir = tmp / "batches"
        base_dir.mkdir()
        batch_dir.mkdir()

        for part in range(profile.num_base_files):
            key = f"{base_prefix}/part-{part:03d}.parquet"
            local_file = base_dir / f"part-{part:03d}.parquet"
            if need_base:
                start_id = part * profile.rows_per_file + 1
                order_ids = np.arange(start_id, start_id + profile.rows_per_file, dtype=np.int64)
                tbl = build_arrow_rows(rng_base, order_ids, updated_seq=0, base_rows=profile.base_rows)
                pq.write_table(
                    tbl,
                    local_file,
                    compression="zstd",
                    compression_level=3,
                    row_group_size=profile.row_group_size,
                )
                sz = local_file.stat().st_size
                s3.upload_file(str(local_file), bucket, key)
            else:
                s3.download_file(bucket, key, str(local_file))
                sz = local_file.stat().st_size
            fsha = sha256_file(local_file)
            base_bytes += sz
            file_sizes.append(sz)
            base_manifest_entries.append((key, sz, fsha))

        print(
            f"[base] {profile.name}: {profile.num_base_files} files, "
            f"total={base_bytes/1e6:.2f} MB, avg={np.mean(file_sizes)/1e6:.2f} MB/file "
            f"({base_bytes/profile.base_rows:.1f} B/row zstd)",
            flush=True,
        )

        cdc_seed = SEED + (101 if args.dist == "uniform" else 202) + args.seed_offset
        rng_cdc = np.random.default_rng(cdc_seed)
        live_ids = np.arange(1, profile.base_rows + 1, dtype=np.int64)
        next_new_id = profile.base_rows + 1
        pick_n = profile.updates_per_batch + profile.deletes_per_batch

        base_files_hit_per_batch: list[int] = []
        newest_quarter_hit_share: list[float] = []
        newest_50k_hits_per_batch: list[int] = []
        newest_quarter_id_cutoff = int(profile.base_rows * 0.75)

        for b in range(1, profile.commits + 1):
            picked_pos = sample_positions_without_replacement(
                rng_cdc, len(live_ids), pick_n, args.dist, profile
            )
            newest_50k_hits_per_batch.append(int(np.sum(picked_pos >= (len(live_ids) - 50_000))))

            rng_cdc.shuffle(picked_pos)
            picked_ids = live_ids[picked_pos]
            upd_ids = picked_ids[: profile.updates_per_batch]
            del_ids = picked_ids[profile.updates_per_batch :]
            ins_ids = np.arange(next_new_id, next_new_id + profile.inserts_per_batch, dtype=np.int64)
            next_new_id += profile.inserts_per_batch

            base_touched_ids = picked_ids[picked_ids <= profile.base_rows]
            touched_file_idx = np.unique((base_touched_ids - 1) // profile.rows_per_file)
            base_files_hit_per_batch.append(int(len(touched_file_idx)))
            in_newest_q = int(np.sum(picked_ids > newest_quarter_id_cutoff))
            newest_quarter_hit_share.append(round(in_newest_q / max(1, len(picked_ids)), 4))

            mask = np.ones(len(live_ids), dtype=bool)
            mask[picked_pos[profile.updates_per_batch :]] = False
            live_ids = np.concatenate([live_ids[mask], ins_ids])

            all_ids = np.concatenate([upd_ids, del_ids, ins_ids])
            ops = (
                ["U"] * profile.updates_per_batch
                + ["D"] * profile.deletes_per_batch
                + ["I"] * profile.inserts_per_batch
            )
            batch_tbl = build_arrow_rows(
                rng_cdc, all_ids, updated_seq=b, base_rows=profile.base_rows, ops=ops
            )
            local_batch = batch_dir / f"batch_{b:03d}.parquet"
            pq.write_table(batch_tbl, local_batch, compression="zstd", compression_level=3)
            b_key = f"{batch_prefix}/batch_{b:03d}.parquet"
            s3.upload_file(str(local_batch), bucket, b_key)
            batch_manifest_entries.append((b_key, local_batch.stat().st_size, sha256_file(local_batch)))

        con = duckdb.connect()
        con.execute("SET memory_limit = '4GB';")
        con.execute("SET threads = 6;")
        base_glob = f"{base_dir}/part-*.parquet"
        batch_glob = f"{batch_dir}/batch_*.parquet"

        checkpoints_oracle: dict[str, Any] = {}
        for cp in profile.checkpoints:
            t_cp = time.perf_counter()
            checkpoints_oracle[str(cp)] = eval_oracle_checkpoint(con, profile, base_glob, batch_glob, cp)
            print(
                f"  [oracle] cp={cp:3d} OK in {time.perf_counter() - t_cp:.2f}s "
                f"(rows={checkpoints_oracle[str(cp)]['checksum']['row_count']:,}, "
                f"q2_sel={checkpoints_oracle[str(cp)]['q2_selectivity_frac']:.4f})",
                flush=True,
            )
        con.close()

    theory = expected_files_hit_generalized(profile, args.dist, pick_n)
    base_manifest_sha256 = _hash_manifest(base_manifest_entries)
    input_manifest_sha256 = _hash_manifest(base_manifest_entries + batch_manifest_entries)

    out = {
        "contract_version": CONTRACT_VERSION,
        "scale": profile.name,
        "dist": args.dist,
        "batch_suffix": dsuf,
        "seed": SEED,
        "seed_offset": args.seed_offset,
        "cdc_seed": cdc_seed,
        "base_manifest_sha256": base_manifest_sha256,
        "input_manifest_sha256": input_manifest_sha256,
        "base_rows": profile.base_rows,
        "num_base_files": profile.num_base_files,
        "rows_per_file": profile.rows_per_file,
        "base_parquet_bytes": base_bytes,
        "avg_file_bytes": round(float(np.mean(file_sizes)), 1),
        "bytes_per_row_zstd": round(base_bytes / profile.base_rows, 2),
        "commits": profile.commits,
        "churn_fraction": profile.churn_fraction,
        "updates_per_batch": profile.updates_per_batch,
        "deletes_per_batch": profile.deletes_per_batch,
        "inserts_per_batch": profile.inserts_per_batch,
        "cardenas_yao_theory": theory,
        "ideal_base_files_hit_median": float(np.median(base_files_hit_per_batch)),
        "empirical_base_files_hit_median": float(np.median(base_files_hit_per_batch)),
        "empirical_base_files_hit_min": int(min(base_files_hit_per_batch)),
        "empirical_base_files_hit_max": int(max(base_files_hit_per_batch)),
        "empirical_newest_quarter_share_median": float(np.median(newest_quarter_hit_share)),
        "empirical_newest_50k_hits_median": float(np.median(newest_50k_hits_per_batch)),
        "generation_s": round(time.perf_counter() - t0, 3),
        "checkpoints_oracle": checkpoints_oracle,
    }
    out_dir = Path(f"/results/{profile.name}_{dsuf}")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "oracle.json"
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(
        f"[oracle] saved {out_path} in {out['generation_s']}s | "
        f"base_sha={base_manifest_sha256[:12]} input_sha={input_manifest_sha256[:12]}",
        flush=True,
    )


if __name__ == "__main__":
    main()
