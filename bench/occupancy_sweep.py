"""Célula 0 (SVG 1 — Contrato v1.3): Validação empírica de Yao (1977) com covariância não positiva,
verificação determinística das chaves reais sobre fronteiras reais e simulação Monte Carlo (32M, zstd).

Salva em `/results/occupancy_sweep_32m_v13.json` com:
- `code_sha256`, `base_manifest_sha256` (vinculado ao `results/full32m_uniform/oracle.json`) e
  `running_container_images` (quando passado via `--provenance-json`);
- fronteiras reais `(lo, hi, rows)` validadas como partição disjunta e contígua de `1..32_000_000`;
- `deterministic_files_hit_on_real_bounds`: número exato de arquivos reais atingidos pelas chaves sorteadas,
  fornecendo verificação independente de `numTargetFilesRemoved`;
- `theory_equal_partitions` (Yao exato) e `monte_carlo_real_bounds` (banda p05-p95 sobre fronteiras reais).
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import numpy as np
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bench.config import CONTRACT_VERSION, SEED, get_scale
from bench.provenance import compute_code_fingerprint
from bench.s3_accounting import S3AccountingWindow, delete_s3_prefix_checked, inspect_s3_prefix
from bench.sampling import (
    count_deterministic_files_hit,
    expected_files_hit_generalized,
    sample_positions_without_replacement,
    simulate_files_hit_on_bounds,
    validate_file_bounds,
)
from bench.spark_ops import build_spark

UNIFORM_PS = [2e-6, 5e-6, 1e-5, 2e-5, 5e-5, 2e-4, 2e-3]
LOMAX_PS = [5e-6, 2e-5, 2e-4, 2e-3]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--provenance-json", default=None, help="JSON opcional com running_container_images do host")
    args = parser.parse_args()

    profile = get_scale("full32m")
    bucket = os.environ["S3_BUCKET"]
    s3_prefix = "runs/occupancy_sweep_32m_v13/delta_cow"
    s3a_uri = f"s3a://{bucket}/{s3_prefix}"
    tbl_ref = f"delta.`{s3a_uri}`"
    code_fp = compute_code_fingerprint(Path("/workspace"))

    oracle_path = Path("/results/full32m_uniform/oracle.json")
    if not oracle_path.exists():
        raise RuntimeError(
            f"Oráculo/base 32M não encontrado em {oracle_path}. Execute generate_dataset.py --scale full32m antes do sweep."
        )
    oracle_data = json.loads(oracle_path.read_text(encoding="utf-8"))
    base_manifest_sha256 = oracle_data.get("base_manifest_sha256")
    if not base_manifest_sha256:
        raise RuntimeError("oracle.json de full32m_uniform não possui base_manifest_sha256 (gere novamente em v1.3)")

    running_images = None
    if args.provenance_json and Path(args.provenance_json).exists():
        running_images = json.loads(Path(args.provenance_json).read_text(encoding="utf-8"))

    spark = build_spark(profile)
    spark.sparkContext.setLogLevel("ERROR")
    t_total = time.perf_counter()

    try:
        print("[occupancy_sweep v1.3] Carregando base 32M (64 arquivos range-ordenados, zstd ~125k RG)...", flush=True)
        delete_s3_prefix_checked(bucket, s3_prefix)
        base_df = (
            spark.read.parquet(f"s3a://{bucket}/datasets/{profile.name}/base/")
            .repartitionByRange(profile.num_base_files, "order_id")
            .sortWithinPartitions("order_id")
        )
        t0 = time.perf_counter()
        (
            base_df.write.format("delta")
            .mode("overwrite")
            .option("compression", "zstd")
            .save(s3a_uri)
        )
        spark.sql(f"ALTER TABLE {tbl_ref} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")
        init_s = round(time.perf_counter() - t0, 2)
        base_inv = inspect_s3_prefix(bucket, s3_prefix)
        base_num_files = base_inv["by_ext"][".parquet"]["count"]
        base_bytes = base_inv["by_ext"][".parquet"]["bytes"]
        clean_version = int(spark.sql(f"DESCRIBE HISTORY {tbl_ref} LIMIT 1").collect()[0]["version"])

        bounds_rows = (
            spark.read.format("delta")
            .load(s3a_uri)
            .withColumn("_file", F.input_file_name())
            .groupBy("_file")
            .agg(
                F.min("order_id").alias("lo"),
                F.max("order_id").alias("hi"),
                F.count("*").alias("rows"),
            )
            .orderBy("lo")
            .collect()
        )
        real_file_bounds = [
            {"lo": int(r["lo"]), "hi": int(r["hi"]), "rows": int(r["rows"])}
            for r in bounds_rows
        ]
        bounds_tuples = [(b["lo"], b["hi"]) for b in real_file_bounds]
        validate_file_bounds(bounds_tuples, profile.base_rows)

        print(
            f"[occupancy_sweep v1.3] Base pronta em {init_s}s: clean_version={clean_version}, "
            f"files={base_num_files}, size={base_bytes/1e6:.2f} MB, base_sha={base_manifest_sha256[:12]}",
            flush=True,
        )

        live_ids = np.arange(1, profile.base_rows + 1, dtype=np.int64)
        k = profile.base_rows / base_num_files
        schema = T.StructType([T.StructField("order_id", T.LongType(), False)])
        points: list[dict[str, Any]] = []

        plan = [("uniform", p) for p in UNIFORM_PS] + [("lomax_recency", p) for p in LOMAX_PS]
        for idx, (dist, p) in enumerate(plan, start=1):
            spark.sql(f"RESTORE TABLE {tbl_ref} TO VERSION AS OF {clean_version}")

            n_upd = max(1, int(round(profile.base_rows * p)))
            rng = np.random.default_rng(SEED + 5000 + idx)
            pos = sample_positions_without_replacement(rng, len(live_ids), n_upd, dist, profile)
            newest_50k_hits = int(np.sum(pos >= (len(live_ids) - 50_000)))
            upd_ids = live_ids[pos]
            det_files_hit = count_deterministic_files_hit(upd_ids, bounds_tuples, profile.base_rows)

            upd_df = spark.createDataFrame([(int(x),) for x in upd_ids.tolist()], schema=schema)
            upd_df.createOrReplaceTempView("upd_keys")

            with S3AccountingWindow() as acc:
                t_m = time.perf_counter()
                spark.sql(
                    f"""
                    MERGE INTO {tbl_ref} AS t
                    USING upd_keys AS s
                    ON t.order_id = s.order_id
                    WHEN MATCHED THEN UPDATE SET t.updated_seq = 999
                    """
                )
                elapsed_s = time.perf_counter() - t_m

            hist_row = spark.sql(f"DESCRIBE HISTORY {tbl_ref} LIMIT 1").collect()[0]
            metrics = dict(hist_row["operationMetrics"] or {})
            files_removed = int(metrics.get("numTargetFilesRemoved", 0))
            files_added = int(metrics.get("numTargetFilesAdded", 0))
            rows_updated = int(metrics.get("numTargetRowsUpdated", 0))
            rows_copied = int(metrics.get("numTargetRowsCopied", 0))

            theory = expected_files_hit_generalized(profile, dist, n_upd, num_files=base_num_files)
            mc = simulate_files_hit_on_bounds(
                profile, dist, n_upd, bounds_tuples, n_trials=1000, seed=SEED + 9000 + idx
            )
            emp_frac = files_removed / base_num_files
            row_write_amp = (rows_updated + rows_copied) / max(1, rows_updated)
            put_bytes = acc.summary["put_payload_bytes"]

            pt = {
                "dist": dist,
                "p": p,
                "p_pct": round(p * 100.0, 6),
                "rows_requested": n_upd,
                "newest_50k_hits": newest_50k_hits,
                "rows_updated": rows_updated,
                "rows_copied": rows_copied,
                "row_write_amplification": round(row_write_amp, 2),
                "base_files": base_num_files,
                "files_rewritten": files_removed,
                "deterministic_files_hit_on_real_bounds": det_files_hit,
                "files_added": files_added,
                "empirical_file_hit_frac": round(emp_frac, 6),
                "theory_equal_partitions": theory,
                "monte_carlo_real_bounds": mc,
                "elapsed_s": round(elapsed_s, 3),
                "put_payload_bytes": put_bytes,
                "req_wire_bytes": acc.summary["req_wire_bytes"],
                "byte_write_amplification_vs_base": round(put_bytes / max(1, base_bytes), 4),
                "s3_requests": acc.summary["total_requests"],
                "s3_accounting": acc.summary,
            }
            points.append(pt)
            print(
                f"  [{dist:13s} p={p*100:7.4f}% ({n_upd:6d} rows, top50k={newest_50k_hits:5d})] "
                f"files={files_removed:2d}/{base_num_files} (det={det_files_hit:2d}, MC={mc['expected_frac']*100:5.1f}% ±{mc['std_files']:.2f}f) | "
                f"row_WA={row_write_amp:9.1f}x | put_payload={put_bytes/1e6:7.1f} MB | {elapsed_s:5.2f}s",
                flush=True,
            )
    finally:
        spark.stop()
        delete_s3_prefix_checked(bucket, s3_prefix)

    out = {
        "contract_version": CONTRACT_VERSION,
        "code_sha256": code_fp["code_sha256"],
        "base_manifest_sha256": base_manifest_sha256,
        "running_container_images": running_images,
        "experiment": "occupancy_sweep_32m_v13",
        "base_rows": profile.base_rows,
        "base_files": base_num_files,
        "rows_per_file_k": k,
        "base_parquet_bytes": base_bytes,
        "real_file_bounds": real_file_bounds,
        "total_wall_s": round(time.perf_counter() - t_total, 2),
        "points": points,
    }
    out_path = Path("/results/occupancy_sweep_32m_v13.json")
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"[occupancy_sweep v1.3] Salvo em {out_path} ({out['total_wall_s']}s)", flush=True)


if __name__ == "__main__":
    main()
