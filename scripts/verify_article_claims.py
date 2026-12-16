#!/usr/bin/env python3
"""Automated quantitative claim verifier for the Lakehouse Mutability Benchmark (Contract v1.3).

Lives in `scripts/` (outside `TRACKED_GLOBS`) so the frozen `code_sha256`
(`1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`) remains intact.
Independently recomputes from raw `results/` artifacts (JSON summaries + `C3/access.jsonl.gz`)
all 35 quantitative ratios, percentages, payload volumes, sub-timer splits, and wire-forensic
metrics reported in Part 1, with optional text-anchor verification against Markdown files.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from generate_editorial_svgs import FROZEN_CODE_SHA256, load_certified_data, target_dml_metrics  # noqa: E402


def check_close(checks: list[tuple[str, bool, str]], name: str, actual: float, expected: float, tol: float) -> None:
    ok = abs(actual - expected) <= tol
    checks.append((name, ok, f"observed={actual:.6f} | expected={expected:.6f} (±{tol})"))


def main() -> int:
    ap = argparse.ArgumentParser(description="Verify all quantitative claims from raw Contract v1.3 artifacts.")
    ap.add_argument("--results-dir", type=Path, default=ROOT / "results")
    ap.add_argument("--article-pt", type=Path, default=None, help="Optional path to PT-BR Markdown article.")
    ap.add_argument("--article-en", type=Path, default=None, help="Optional path to EN Markdown article.")
    args = ap.parse_args()

    data = load_certified_data(args.results_dir)
    checks: list[tuple[str, bool, str]] = []

    # 1. C0 Occupancy sweep
    pts = data["sweep"]["points"]
    u64k = [p for p in pts if p["dist"] == "uniform" and p["rows_requested"] == 64000][0]
    l64k = [p for p in pts if p["dist"] == "lomax_recency" and p["rows_requested"] == 64000][0]
    u64 = [p for p in pts if p["dist"] == "uniform" and p["rows_requested"] == 64][0]
    check_close(checks, "C0 7.0603x PUT reduction at p=0.2%", u64k["put_payload_bytes"] / l64k["put_payload_bytes"], 7.060329, 1e-4)
    check_close(
        checks,
        "C0 319,324x row write amplification at m=64",
        (u64["rows_copied"] + u64["rows_updated"]) / u64["rows_updated"],
        319324.1875,
        0.5,
    )
    det_11 = all(int(p["files_rewritten"]) == int(p["deterministic_files_hit_on_real_bounds"]) for p in pts)
    checks.append(("C0 11/11 deterministic match on snapshot bounds", det_11, f"{len(pts)}/11 points reconciled"))

    # 2. C1 vs C2 (0 ms)
    c1_cow = target_dml_metrics(data["c1"], "delta_cow")
    c2_cow = target_dml_metrics(data["c2"], "delta_cow")
    c3_cow = target_dml_metrics(data["c3"], "delta_cow")
    c2_dv = target_dml_metrics(data["c2"], "delta_dv")
    c3_dv = target_dml_metrics(data["c3"], "delta_dv")
    c1_v3 = target_dml_metrics(data["c1"], "iceberg_v3_dv")
    c2_v3 = target_dml_metrics(data["c2"], "iceberg_v3_dv")
    c3_v3 = target_dml_metrics(data["c3"], "iceberg_v3_dv")
    c3_v2 = target_dml_metrics(data["c3"], "iceberg_v2_mor")
    c3_s3a = target_dml_metrics(data["c3"], "iceberg_v3_s3a")
    c1_puf = target_dml_metrics(data["c1"], "ducklake_puffin")
    c2_puf = target_dml_metrics(data["c2"], "ducklake_puffin")
    c2_inl = target_dml_metrics(data["c2"], "ducklake_inline")
    c3_inl = target_dml_metrics(data["c3"], "ducklake_inline")

    check_close(checks, "C1 CoW DML+VACUUM = 10,072.308 s", c1_cow["total_s"], 10072.308, 0.05)
    check_close(checks, "C1 CoW pure DML = 9,498.252 s", c1_cow["dml_s"], 9498.252, 0.05)
    check_close(checks, "C2 CoW DML+VACUUM = 1,225.374 s", c2_cow["total_s"], 1225.374, 0.05)
    check_close(checks, "C2 CoW pure DML = 1,075.530 s", c2_cow["dml_s"], 1075.530, 0.05)
    check_close(checks, "C1/C2 CoW PUT ratio = 7.629x", c1_cow["put_total"] / c2_cow["put_total"], 7.6292, 1e-3)
    check_close(checks, "C1/C2 CoW DML+VAC ratio = 8.220x", c1_cow["total_s"] / c2_cow["total_s"], 8.2198, 1e-3)
    check_close(checks, "C1/C2 CoW pure DML ratio = 8.831x", c1_cow["dml_s"] / c2_cow["dml_s"], 8.8312, 1e-3)
    check_close(checks, "C1 DuckLake Puffin / Iceberg v3 DV PUT = 83.35x", c1_puf["put_dv"] / c1_v3["put_dv"], 83.350, 0.02)
    check_close(checks, "C2 DuckLake Puffin / Iceberg v3 DV PUT = 90.22x", c2_puf["put_dv"] / c2_v3["put_dv"], 90.219, 0.02)

    # 3. C2 vs C3 (0 ms -> 25 ms)
    check_close(checks, "C3/C2 Delta DV DML jump = 10.873x", c3_dv["total_s"] / c2_dv["total_s"], 10.8732, 1e-3)
    check_close(checks, "C3 Delta DV / CoW+VAC = 5.832x", c3_dv["total_s"] / c3_cow["total_s"], 5.8322, 1e-3)
    check_close(checks, "C3 Delta DV / CoW pure DML = 6.619x", c3_dv["total_s"] / c3_cow["dml_s"], 6.6187, 1e-3)
    check_close(checks, "C3 S3A vs S3FileIO DML penalty = +31.25%", (c3_s3a["total_s"] / c3_v3["total_s"] - 1.0) * 100.0, 31.2497, 0.02)
    check_close(checks, "C3 S3A vs S3FileIO request penalty = +38.97%", (c3_s3a["reqs"] / c3_v3["reqs"] - 1.0) * 100.0, 38.9736, 0.02)
    check_close(checks, "C3 Iceberg v3 vs v2 DML time reduction = 21.78%", (1.0 - c3_v3["total_s"] / c3_v2["total_s"]) * 100.0, 21.7807, 0.02)
    check_close(checks, "C3 DuckLake Inline net variation = +0.793%", (c3_inl["total_s"] / c2_inl["total_s"] - 1.0) * 100.0, 0.7930, 0.02)
    check_close(checks, "C3-C2 DuckLake Inline cdc_load_s delta = +29.64 s", c3_inl["cdc_load_s"] - c2_inl["cdc_load_s"], 29.636, 0.05)
    check_close(checks, "C3-C2 DuckLake Inline dml_tx_s delta = -26.65 s", c3_inl["dml_tx_s"] - c2_inl["dml_tx_s"], -26.654, 0.05)

    # 4. Read debt, REORG recovery & LGPD inventory
    q2_c2_dv = float(data["c2"]["targets"]["delta_dv"]["checkpoints"]["100"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"])
    q2_c3_dv = float(data["c3"]["targets"]["delta_dv"]["checkpoints"]["100"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"])
    q2_c3_cow = float(data["c3"]["targets"]["delta_cow"]["checkpoints"]["100"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"])
    q2_c3_dv_pc = float(data["c3"]["targets"]["delta_dv"]["checkpoints"]["post_compact"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"])
    check_close(checks, "C3/C2 Delta DV cold Q2 @100 = 26.39x", q2_c3_dv / q2_c2_dv, 26.387, 0.02)
    check_close(checks, "C3 Delta DV / CoW cold Q2 @100 = 104.19x", q2_c3_dv / q2_c3_cow, 104.188, 0.02)
    check_close(checks, "C3 Delta DV REORG Q2 recovery = 86.70x", q2_c3_dv / q2_c3_dv_pc, 86.697, 0.02)

    ddv_comp = data["c3"]["targets"]["delta_dv"]["compaction"]
    obs_pq_cnt = int(ddv_comp["after_s3"]["by_ext"][".parquet"]["count"]) - int(ddv_comp["active_snapshot_after"]["active_data_files"])
    obs_pq_mb = (int(ddv_comp["after_s3"]["by_ext"][".parquet"]["bytes"]) - int(ddv_comp["active_snapshot_after"]["active_live_data_bytes"])) / 1e6
    checks.append(("C3 post-REORG unreferenced Parquets = 713", obs_pq_cnt == 713, f"observed={obs_pq_cnt}"))
    check_close(checks, "C3 post-REORG unreferenced Parquet MB = 521.28 MB", obs_pq_mb, 521.278, 0.05)

    # 5. PostgreSQL Inline bytes/live row & post-flush retention
    inl_seg = data["c3"]["targets"]["ducklake_inline"]["merge_segments"][-1]["batches"][-1]["pg_accounting"]
    b_per_live = int(inl_seg["inlined_data_table_bytes_after"]) / int(inl_seg["inlined_data_rows_active_after"])
    post_flush_b = int(data["c3"]["targets"]["ducklake_inline"]["compaction"]["pg_accounting"]["inlined_data_table_bytes_after"])
    post_flush_rows = int(data["c3"]["targets"]["ducklake_inline"]["compaction"]["pg_accounting"]["inlined_data_rows_active_after"])
    check_close(checks, "C3 DuckLake Inline B/live row = 1,299.55", b_per_live, 1299.546, 0.05)
    checks.append(("C3 DuckLake Inline post-flush 0 live rows retaining 1.26 GB", post_flush_rows == 0 and post_flush_b > 1_250_000_000, f"rows={post_flush_rows}, bytes={post_flush_b}"))

    # 6. Wire forensics from C3 access.jsonl.gz
    cf = data["c3_forensics"]
    st = cf["stacks"]
    tl = cf["q2_timeline"]
    check_close(checks, "Wire: Spark Iceberg S3FileIO DV payload amp = 1.29x", st["spark_iceberg_s3fileio"]["payload_amp"], 1.2876, 0.01)
    check_close(checks, "Wire: Spark Iceberg S3A DV payload amp = 63.9x", st["spark_iceberg_s3a"]["payload_amp"], 63.900, 0.05)
    check_close(
        checks,
        "Wire: S3A / S3FileIO Iceberg Puffin bytes = 49.7x",
        st["spark_iceberg_s3a"]["dv_bytes"] / st["spark_iceberg_s3fileio"]["dv_bytes"],
        49.7016,
        0.02,
    )
    check_close(checks, "Wire: Spark Delta DV / Spark CoW cold Q2 = 18.0x", st["spark_delta_s3a"]["q2_ms"] / cf["spark_cow_q2_ms"], 18.0250, 0.02)
    check_close(checks, "Wire: DuckDB Delta DV cold Q2 payload amp = 184.6x", st["duckdb_delta_kernel"]["payload_amp"], 184.6262, 0.02)
    checks.append(("Wire: DuckDB Delta DV cold Q2 max_zero_gap_s == 0", tl["max_zero_gap_s"] == 0, f"max_zero_gap_s={tl['max_zero_gap_s']}"))
    check_close(checks, "Wire: 0101.json GET 206 resume = 26 ms", tl["resume_206_ms"], 26.0, 2.0)

    # 7. Optional Markdown text-anchor verification (when --article-pt / --article-en are provided)
    for label, path, req_anchors, banned in [
        (
            "PT-BR",
            args.article_pt,
            ["9.498,3 / 574,1", "1.075,5 / 149,8", "06-dv-read-amplification-pt.svg", "184,6×", "41,65 s", "max_zero_gap = 0 s", "713", "521,3 MB", "RFC 9110", "10.1145/359461.359475"],
            ["não oferece `seek()`", "Se 90% dos updates"],
        ),
        (
            "EN",
            args.article_en,
            ["9,498.3 / 574.1", "1,075.5 / 149.8", "06-dv-read-amplification-en.svg", "184.6×", "41.65 s", "max_zero_gap = 0 s", "713", "521.3 MB", "RFC 9110", "10.1145/359461.359475"],
            ["offers no `seek()`", "If 90% of updates"],
        ),
    ]:
        if path is not None:
            if not path.exists():
                checks.append((f"Article {label}: file exists", False, f"not found: {path}"))
            else:
                txt = path.read_text(encoding="utf-8")
                missing = [a for a in req_anchors if a not in txt]
                found_banned = [b for b in banned if b in txt]
                checks.append((f"Article {label}: all quantitative anchors present", not missing, f"missing={missing}"))
                checks.append((f"Article {label}: zero stale claims", not found_banned, f"found={found_banned}"))

    ok_n = sum(1 for _, ok, _ in checks if ok)
    fail_n = len(checks) - ok_n
    print(f"Frozen code_sha256: {FROZEN_CODE_SHA256}")
    for name, ok, detail in checks:
        tag = "OK  " if ok else "FAIL"
        print(f"[{tag}] {name} -> {detail}")
    print(f"\nSummary verify_article_claims: {ok_n} OK | {fail_n} FAIL")
    return 0 if fail_n == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
