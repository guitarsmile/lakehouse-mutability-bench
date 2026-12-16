"""Leitor unificado C++ (DuckDB 2.0.1) — Contrato v1.1.

Melhorias v1.1:
- Suporte a consulta isolada (--queries q1_point_lookup) para 1 processo fresco por query fria.
- Controle explícito de `enable_external_file_cache` (`off` vs. `on`).
- Suporte a modos justos de leitura do Delta (`scan`, `attach`, `attach_pin`).
- Auditoria física de Parquet via `parquet_metadata()` (codec, row groups, sobreposição de min/max order_id).
- Verificação matemática bidirecional `EXCEPT ALL` contra o oráculo relacional no checkpoint final.
- Export de versões exatas das extensões (`duckdb_extensions()`) para proveniência.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import psycopg

from bench.config import ALL_TARGETS, analytical_queries, duckdb_checksum_sql, get_scale
from bench.ducklake_ops import pg_dbname
from bench.s3_accounting import S3AccountingWindow


def resolve_iceberg_metadata_from_pg(run_id: str, target: str) -> tuple[str, float]:
    """Consulta o ponteiro metadata_location do Iceberg no PG dentro do próprio leitor (sob pg_netem ativo)."""
    cat = "iceberg_s3a" if target == "iceberg_v3_s3a" else "iceberg"
    ns = run_id.replace("-", "_")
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
            (cat, ns, target),
        )
        row = cur.fetchone()
    discovery_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    if not row:
        raise RuntimeError(f"metadata_location ausente no PG para {cat}.{ns}.{target}")
    return str(row[0]).replace("s3a://", "s3://"), discovery_ms


def connect_duckdb(cache_enabled: bool) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET memory_limit = '5GB';")
    con.execute("SET threads = 6;")
    con.execute(f"SET enable_external_file_cache = {'true' if cache_enabled else 'false'};")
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
    return con


def attach_target(
    con: duckdb.DuckDBPyConnection,
    run_id: str,
    target: str,
    metadata_location: str | None,
    delta_mode: str,
) -> str:
    bucket = os.environ["S3_BUCKET"]
    if target.startswith("delta_"):
        loc = metadata_location or f"s3://{bucket}/runs/{run_id}/{target}"
        if delta_mode == "scan":
            return f"delta_scan('{loc}')"
        if delta_mode == "attach":
            con.execute(f"ATTACH '{loc}' AS d_tbl (TYPE delta);")
            return "d_tbl"
        if delta_mode == "attach_pin":
            con.execute(f"ATTACH '{loc}' AS d_tbl (TYPE delta, PIN_SNAPSHOT);")
            return "d_tbl"
        raise ValueError(f"delta_mode inválido: {delta_mode}")

    if target.startswith("iceberg_"):
        if not metadata_location:
            raise ValueError(f"--metadata-location obrigatório para {target}")
        return f"iceberg_scan('{metadata_location}')"

    dbname = pg_dbname(run_id, target)
    s3_prefix = f"runs/{run_id}/{target}"
    pg_conn = (
        f"dbname={dbname} host={os.environ['POSTGRES_HOST']} "
        f"port={os.environ['POSTGRES_PORT']} user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    con.execute(
        f"ATTACH 'ducklake:postgres:{pg_conn}' AS dl (DATA_PATH 's3://{bucket}/{s3_prefix}/', READ_ONLY);"
    )
    return "dl.main.orders"


def audit_parquet_layout(
    con: duckdb.DuckDBPyConnection,
    s3_glob: str | None = None,
    file_uris: list[str] | None = None,
) -> dict[str, Any]:
    """Audita codec real, row groups e sobreposição de Zone Maps (order_id min/max) via parquet_metadata()."""
    if file_uris:
        quoted = ", ".join("'" + u.replace("'", "''") + "'" for u in file_uris)
        src_expr = f"[{quoted}]"
        src_desc = f"active_files_list({len(file_uris)})"
    elif s3_glob:
        src_expr = f"'{s3_glob}'"
        src_desc = s3_glob
    else:
        raise ValueError("Informe file_uris ou s3_glob")

    rg_row = con.execute(
        f"""
        SELECT
            COUNT(DISTINCT file_name) AS num_files,
            COUNT(DISTINCT (file_name, row_group_id)) AS total_row_groups,
            MIN(row_group_num_rows) AS min_rg_rows,
            MAX(row_group_num_rows) AS max_rg_rows,
            CAST(MEDIAN(row_group_num_rows) AS BIGINT) AS median_rg_rows,
            LIST(DISTINCT compression) AS codecs
        FROM parquet_metadata({src_expr})
        """
    ).fetchone()

    # Inspeciona min/max de order_id por arquivo para medir sobreposição de Zone Maps pós-MERGE
    bounds = con.execute(
        f"""
        SELECT
            file_name,
            MIN(CAST(stats_min_value AS BIGINT)) AS lo,
            MAX(CAST(stats_max_value AS BIGINT)) AS hi
        FROM parquet_metadata({src_expr})
        WHERE path_in_schema = 'order_id' AND stats_min_value IS NOT NULL
        GROUP BY file_name
        ORDER BY lo, hi
        """
    ).fetchall()

    overlaps = 0
    max_hi = None
    for _, lo, hi in bounds:
        if max_hi is not None and lo <= max_hi:
            overlaps += 1
        max_hi = hi if max_hi is None else max(max_hi, hi)

    return {
        "source": src_desc,
        "num_files": int(rg_row[0] or 0),
        "total_row_groups": int(rg_row[1] or 0),
        "min_rg_rows": int(rg_row[2] or 0),
        "max_rg_rows": int(rg_row[3] or 0),
        "median_rg_rows": int(rg_row[4] or 0),
        "codecs": list(rg_row[5] or []),
        "files_with_order_id_stats": len(bounds),
        "overlapping_file_intervals": overlaps,
        "overlap_frac": round(overlaps / max(1, len(bounds)), 4),
    }


def run_exact_except_all(
    con: duckdb.DuckDBPyConnection, table_expr: str, scale: str, batch_suffix: str, cp: int
) -> dict[str, int]:
    """Prova matemática bidirecional EXCEPT ALL (target vs. oráculo relacional) sem risco de colisão."""
    bucket = os.environ["S3_BUCKET"]
    base_glob = f"s3://{bucket}/datasets/{scale}/base/part-*.parquet"
    batch_glob = f"s3://{bucket}/datasets/{scale}/batches_{batch_suffix}/batch_*.parquet"
    if cp == 0:
        con.execute(f"CREATE OR REPLACE TEMP VIEW ref_oracle AS SELECT * FROM read_parquet('{base_glob}')")
    else:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW ref_cdc AS
            SELECT * EXCLUDE (rn)
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_seq DESC) AS rn
                FROM read_parquet('{batch_glob}')
                WHERE updated_seq <= {cp}
            ) WHERE rn = 1
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW ref_oracle AS
            SELECT b.* FROM read_parquet('{base_glob}') b
            ANTI JOIN ref_cdc c ON b.order_id = c.order_id
            UNION ALL
            SELECT c.* EXCLUDE (op) FROM ref_cdc c WHERE c.op <> 'D'
            """
        )
    extra_in_target = int(
        con.execute(f"SELECT COUNT(*) FROM (SELECT * FROM {table_expr} EXCEPT ALL SELECT * FROM ref_oracle)").fetchone()[0]
    )
    missing_in_target = int(
        con.execute(f"SELECT COUNT(*) FROM (SELECT * FROM ref_oracle EXCEPT ALL SELECT * FROM {table_expr})").fetchone()[0]
    )
    return {
        "extra_in_target": extra_in_target,
        "missing_in_target": missing_in_target,
        "exact_match": extra_in_target == 0 and missing_in_target == 0,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", required=True, choices=["dryrun", "full32m", "scale100m"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--target", required=True, choices=ALL_TARGETS)
    parser.add_argument("--metadata-location", default=None)
    parser.add_argument("--mode", required=True, choices=["cold", "warm", "audit_parquet", "dump_provenance"])
    parser.add_argument("--cache-mode", default="off", choices=["off", "on"])
    parser.add_argument("--delta-mode", default="attach_pin", choices=["scan", "attach", "attach_pin"])
    parser.add_argument("--queries", default="q1_point_lookup,q2_recent_range_agg,q3_full_scan_agg")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--with-checksum", action="store_true")
    parser.add_argument("--except-all-cp", type=int, default=None)
    parser.add_argument("--dist", default="uniform", choices=["uniform", "lomax_recency"])
    parser.add_argument("--batch-suffix", default=None)
    parser.add_argument("--resolve-iceberg-pg", action="store_true")
    parser.add_argument("--parquet-glob", default=None)
    parser.add_argument("--parquet-files-json", default=None)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    profile = get_scale(args.scale)
    cache_enabled = args.cache_mode == "on"
    con = connect_duckdb(cache_enabled=cache_enabled)

    try:
        if args.mode == "dump_provenance":
            exts = [
                {"name": r[0], "version": r[1], "install_mode": r[2]}
                for r in con.execute(
                    "SELECT extension_name, extension_version, install_mode "
                    "FROM duckdb_extensions() WHERE loaded ORDER BY 1"
                ).fetchall()
            ]
            out = {"duckdb_version": duckdb.__version__, "extensions": exts}
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(out, indent=2), encoding="utf-8")
            return

        if args.mode == "audit_parquet":
            file_uris = None
            if args.parquet_files_json:
                file_uris = json.loads(Path(args.parquet_files_json).read_text(encoding="utf-8"))
            if not file_uris and not args.parquet_glob:
                raise ValueError("--parquet-files-json ou --parquet-glob obrigatório para audit_parquet")
            out = audit_parquet_layout(con, s3_glob=args.parquet_glob, file_uris=file_uris)
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(out, indent=2), encoding="utf-8")
            return

        # Descoberta de snapshot Iceberg medida no leitor sob o regime pg_netem ativo (quando solicitado)
        discovery_ms = 0.0
        eff_meta_loc = args.metadata_location
        if args.target.startswith("iceberg_") and (args.resolve_iceberg_pg or not eff_meta_loc):
            eff_meta_loc, discovery_ms = resolve_iceberg_metadata_from_pg(args.run_id, args.target)

        # Mede também o custo de ATTACH (Delta ATTACH / DuckLake)
        with S3AccountingWindow() as attach_acc:
            t_att = time.perf_counter()
            table_expr = attach_target(con, args.run_id, args.target, eff_meta_loc, args.delta_mode)
            attach_ms = round((time.perf_counter() - t_att) * 1000.0, 2)

        all_qs = analytical_queries(table_expr, profile)
        selected_qs = [q.strip() for q in args.queries.split(",") if q.strip()]
        result_queries: dict[str, Any] = {}
        checksum: dict[str, int] | None = None
        except_all_res: dict[str, Any] | None = None

        if args.mode == "cold":
            for qname in selected_qs:
                sql = all_qs[qname]
                with S3AccountingWindow() as acc:
                    t0 = time.perf_counter()
                    rows = con.execute(sql).fetchall()
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                result_queries[qname] = {
                    "cold_ms": round(dt_ms, 2),
                    "discovery_ms": discovery_ms,
                    "attach_ms": attach_ms,
                    "total_client_ms": round(discovery_ms + attach_ms + dt_ms, 2),
                    "cold_s3": acc.summary,
                    "result_rows": [list(r) for r in rows],
                }
        else:
            for qname in selected_qs:
                sql = all_qs[qname]
                _ = con.execute(sql).fetchall()  # warm-up descartado
                raw_ms: list[float] = []
                warm_s3_reps: list[dict[str, Any]] = []
                last_s3: dict[str, Any] = {}
                last_rows: list[list[Any]] = []
                for _ in range(args.reps):
                    with S3AccountingWindow() as acc:
                        t0 = time.perf_counter()
                        rows = con.execute(sql).fetchall()
                        raw_ms.append(round((time.perf_counter() - t0) * 1000.0, 2))
                    last_s3 = acc.summary
                    warm_s3_reps.append(acc.summary)
                    last_rows = [list(r) for r in rows]
                arr = np.array(raw_ms, dtype=float)
                p25 = float(np.percentile(arr, 25))
                p75 = float(np.percentile(arr, 75))
                result_queries[qname] = {
                    "warm_median_ms": round(float(np.median(arr)), 2),
                    "warm_p25_ms": round(p25, 2),
                    "warm_p75_ms": round(p75, 2),
                    "warm_iqr_ms": round(p75 - p25, 2),
                    "warm_raw_ms": raw_ms,
                    "warm_s3_last": last_s3,
                    "warm_s3_reps": warm_s3_reps,
                    "result_rows": last_rows,
                }

        if args.with_checksum:
            row = con.execute(duckdb_checksum_sql(table_expr)).fetchone()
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
            checksum = dict(zip(cols, [int(v) for v in row]))

        if args.except_all_cp is not None:
            bsuf = args.batch_suffix or args.dist
            except_all_res = run_exact_except_all(con, table_expr, args.scale, bsuf, args.except_all_cp)
    finally:
        con.close()

    out = {
        "action": f"duckdb_read_{args.mode}",
        "target": args.target,
        "cache_mode": args.cache_mode,
        "delta_mode": args.delta_mode if args.target.startswith("delta_") else None,
        "discovery_ms": discovery_ms,
        "attach_ms": attach_ms,
        "attach_s3": attach_acc.summary,
        "table_expr": table_expr,
        "queries": result_queries,
        "checksum": checksum,
        "except_all": except_all_res,
    }
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
