#!/usr/bin/env python3
"""Célula 7 (Contrato v1.3): Ciclos independentes de compactação em T ∈ {10, 25, 50, 100} para estimar T*.

Para cada horizonte T testado e cada alvo:
1. Inicializa tabela limpa (sem compartilhar estado mutado entre horizontes);
2. Executa commits 1..T sob o regime de rede configurado, medindo escrita e leitura em T;
3. Executa compactação em T e mede leitura pós-compactação;
4. Continua por `post_commits` (padrão 5) lotes pós-manutenção (`T+1..T+post_commits`) para medir o
   trabalho posterior à compactação;
5. Avalia função explícita de custo médio por commit parametrizada por `R_q` (leituras/commit),
   tarifa compute, S3 e RDS PostgreSQL;
6. Limpa o prefixo S3 e o banco PG daquele horizonte antes de passar ao próximo (protegendo o disco).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from bench.config import ALL_TARGETS, CONTRACT_VERSION, SPARK_TARGETS, VALID_DISTS, get_scale  # noqa: E402
from bench.orchestrate import (  # noqa: E402
    batch_suffix,
    drop_os_caches,
    load_json,
    run_cmd,
    run_duckdb_reader,
    run_ducklake_action,
    run_spark_action,
    set_pg_netem,
    set_s3_netem,
    validate_network_calibration_or_fail,
)
from bench.provenance import compute_code_fingerprint, inspect_running_container_images  # noqa: E402

# Parâmetros explícitos de referência de custo (AWS us-east-1, documentados no Doc 02)
DEFAULT_COST_PARAMS = {
    "vcpu_usd_per_hour": 0.048,      # referência ~m6i.2xlarge ($0.384/h / 8 vCPUs)
    "compute_vcpus": 6,
    "s3_storage_usd_per_gb_month": 0.023,
    "rds_storage_usd_per_gb_month": 0.115,  # ~5x S3 Standard (gp3 RDS)
    "retention_hours": 168.0,        # 7 dias padrão
}


def compute_cycle_cost_curve(
    horizon_t: int,
    write_time_s: float,
    compact_time_s: float,
    read_q2_s_at_t: float,
    s3_request_usd_cycle: float,
    avg_s3_gb: float,
    avg_pg_gb: float,
    rq_grid: tuple[float, ...] = (0.0, 1.0, 5.0, 20.0, 100.0),
    cost_params: dict[str, float] | None = None,
) -> dict[str, dict[str, float]]:
    """Calcula custo médio por commit em função da razão leitura/escrita R_q (modelo explícito)."""
    cp = dict(DEFAULT_COST_PARAMS)
    if cost_params:
        cp.update(cost_params)
    usd_per_compute_s = (cp["vcpu_usd_per_hour"] * cp["compute_vcpus"]) / 3600.0
    storage_usd_per_cycle_approx = (
        (avg_s3_gb * cp["s3_storage_usd_per_gb_month"] + avg_pg_gb * cp["rds_storage_usd_per_gb_month"])
        * (cp["retention_hours"] / 730.0)
    )
    out: dict[str, dict[str, float]] = {}
    for rq in rq_grid:
        # Aproximação trapezoidal para custo de leitura no ciclo (crescimento médio ao longo de T)
        read_compute_s = horizon_t * rq * read_q2_s_at_t
        compute_usd = (write_time_s + compact_time_s + read_compute_s) * usd_per_compute_s
        total_usd = compute_usd + s3_request_usd_cycle + storage_usd_per_cycle_approx
        out[f"rq_{rq:g}"] = {
            "total_cycle_usd": round(total_usd, 6),
            "usd_per_commit": round(total_usd / max(1, horizon_t), 6),
            "compute_usd": round(compute_usd, 6),
            "s3_req_usd": round(s3_request_usd_cycle, 6),
            "storage_usd": round(storage_usd_per_cycle_approx, 6),
        }
    return out


def cleanup_horizon_artifacts(run_id: str, target: str) -> None:
    safe_ns = run_id.replace("-", "_")
    prefixes = [f"runs/{run_id}/{target}/"]
    if target == "iceberg_v3_s3a":
        prefixes = [f"runs_iceberg_s3a/{safe_ns}/{target}/"]
    elif target.startswith("iceberg_"):
        prefixes = [f"runs_iceberg/{safe_ns}/{target}/"]
    cmd = [
        "docker", "compose", "exec", "-T", "duckdb", "python3",
        "/workspace/bench/cleanup_run.py", "--prefixes", *prefixes,
    ]
    if target.startswith("ducklake_"):
        db_prefix = f"dl_{run_id}_{target}".replace("-", "_").lower()[:60]
        cmd += ["--pg-db-prefixes", db_prefix]
    elif target.startswith("iceberg_"):
        cmd += ["--iceberg-namespaces", safe_ns]
    run_cmd(cmd)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", default="full32m", choices=["dryrun", "full32m"])
    parser.add_argument("--dist", required=True, choices=VALID_DISTS)
    parser.add_argument("--netem", default="25ms", choices=["off", "15ms", "25ms", "30ms"])
    parser.add_argument("--pg-netem", default="off", choices=["off", "3ms", "5ms"])
    parser.add_argument("--horizons", default="10,25,50,100")
    parser.add_argument("--post-commits", type=int, default=5)
    parser.add_argument("--targets", default="delta_cow,delta_dv,iceberg_v3_dv,ducklake_puffin,ducklake_inline")
    parser.add_argument("--run-prefix", default="v13_tstar")
    args = parser.parse_args()

    profile = get_scale(args.scale)
    horizons = [int(h.strip()) for h in args.horizons.split(",") if h.strip()]
    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    for t in targets:
        if t not in ALL_TARGETS:
            raise ValueError(f"Target inválido: {t}")
    if max(horizons) > profile.commits:
        raise ValueError(f"Horizonte {max(horizons)} excede commits do perfil {profile.name} ({profile.commits})")

    code_fp = compute_code_fingerprint(ROOT)
    running_images = inspect_running_container_images()
    dsuf = batch_suffix(args.dist, 0)
    t_start = time.perf_counter()

    results_out: dict[str, Any] = {
        "contract_version": CONTRACT_VERSION,
        "experiment": "compaction_tstar_independent_cycles",
        "code_sha256": code_fp["code_sha256"],
        "running_container_images": running_images,
        "scale": profile.name,
        "dist": args.dist,
        "netem": args.netem,
        "pg_netem": args.pg_netem,
        "horizons": horizons,
        "post_commits": args.post_commits,
        "cost_params": DEFAULT_COST_PARAMS,
        "targets": {},
    }

    try:
        set_s3_netem(args.netem)
        set_pg_netem(args.pg_netem)
        calib_label = f"{args.run_prefix}_{args.dist}_{args.netem}_{int(time.time())}"
        run_cmd(
            [
                "docker", "compose", "exec", "-T", "duckdb", "python3",
                "/workspace/bench/gate1_network.py", "--label", calib_label, "--iters", "20",
            ]
        )
        calib = load_json(ROOT / "results" / f"spike_gate1_{calib_label}.json")
        validate_network_calibration_or_fail(calib, args.netem, args.pg_netem)
        results_out["network_calibration"] = calib

        for target in targets:
            results_out["targets"][target] = {}
            for h in horizons:
                run_id = f"{args.run_prefix}_{profile.name}_{args.dist}_T{h}"
                print(f"\n[T*] target={target} horizon=T={h} (ciclo independente {run_id})", flush=True)

                set_s3_netem("off")
                set_pg_netem("off")
                init_rel = f"{run_id}/{target}/init.json"
                if target in SPARK_TARGETS:
                    run_spark_action(["--scale", profile.name, "--run-id", run_id, "--target", target, "--action", "init", "--out", f"/results/{init_rel}"])
                else:
                    run_ducklake_action(["--scale", profile.name, "--run-id", run_id, "--target", target, "--action", "init", "--out", f"/results/{init_rel}"])
                init_res = load_json(ROOT / "results" / init_rel)

                set_s3_netem(args.netem)
                set_pg_netem(args.pg_netem)
                merge_rel = f"{run_id}/{target}/merge_001_{h:03d}.json"
                margs = [
                    "--scale", profile.name, "--run-id", run_id, "--target", target,
                    "--action", "merge", "--dist", args.dist, "--batch-suffix", dsuf,
                    "--from-batch", "1", "--to-batch", str(h), "--out", f"/results/{merge_rel}",
                ]
                if target in SPARK_TARGETS:
                    run_spark_action(margs)
                else:
                    run_ducklake_action(margs)
                merge_res = load_json(ROOT / "results" / merge_rel)

                # Leitura fria Q2 em T
                drop_os_caches()
                rargs = [
                    "--scale", profile.name, "--run-id", run_id, "--target", target,
                    "--mode", "cold", "--cache-mode", "off", "--delta-mode", "attach_pin",
                    "--queries", "q2_recent_range_agg",
                ]
                if target.startswith("iceberg_"):
                    rargs.append("--resolve-iceberg-pg")
                read_at_t = run_duckdb_reader(rargs, f"{run_id}/{target}/cold_q2_T{h}.json")

                # Compactação em T
                comp_rel = f"{run_id}/{target}/compact_T{h}.json"
                cargs = ["--scale", profile.name, "--run-id", run_id, "--target", target, "--action", "compact", "--out", f"/results/{comp_rel}"]
                if target in SPARK_TARGETS:
                    run_spark_action(cargs)
                else:
                    run_ducklake_action(cargs)
                comp_res = load_json(ROOT / "results" / comp_rel)

                # Leitura fria Q2 pós-compactação
                drop_os_caches()
                read_post_c = run_duckdb_reader(rargs, f"{run_id}/{target}/cold_q2_post_compact_T{h}.json")

                # Continuação pós-manutenção (T+1 .. min(commits, T + post_commits))
                post_merge_res = None
                if h < profile.commits and args.post_commits > 0:
                    end_post = min(profile.commits, h + args.post_commits)
                    pm_rel = f"{run_id}/{target}/post_merge_{h+1:03d}_{end_post:03d}.json"
                    pm_args = [
                        "--scale", profile.name, "--run-id", run_id, "--target", target,
                        "--action", "merge", "--dist", args.dist, "--batch-suffix", dsuf,
                        "--from-batch", str(h + 1), "--to-batch", str(end_post), "--out", f"/results/{pm_rel}",
                    ]
                    if target in SPARK_TARGETS:
                        run_spark_action(pm_args)
                    else:
                        run_ducklake_action(pm_args)
                    post_merge_res = load_json(ROOT / "results" / pm_rel)

                write_s = sum(b["elapsed_s"] + b.get("cow_vacuum_s", 0.0) for b in merge_res["batches"])
                s3_usd = sum(b["s3_accounting"]["estimated_s3_request_usd"] for b in merge_res["batches"]) + comp_res["s3_accounting"]["estimated_s3_request_usd"]
                q2_t_s = read_at_t["queries"]["q2_recent_range_agg"]["total_client_ms"] / 1000.0
                avg_s3_gb = merge_res["s3_inventory"]["total_bytes"] / 1e9
                last_pg = merge_res["batches"][-1].get("pg_accounting") or {}
                avg_pg_gb = last_pg.get("db_size_bytes_after", 0) / 1e9

                cost_curve = compute_cycle_cost_curve(
                    horizon_t=h,
                    write_time_s=write_s,
                    compact_time_s=comp_res["elapsed_s"],
                    read_q2_s_at_t=q2_t_s,
                    s3_request_usd_cycle=s3_usd,
                    avg_s3_gb=avg_s3_gb,
                    avg_pg_gb=avg_pg_gb,
                )

                results_out["targets"][target][f"T{h}"] = {
                    "horizon_t": h,
                    "write_incl_vacuum_s": round(write_s, 3),
                    "compact_s": comp_res["elapsed_s"],
                    "compact_rewritten_bytes": comp_res["bytes_rewritten_s3"],
                    "q2_cold_total_client_ms_at_t": read_at_t["queries"]["q2_recent_range_agg"]["total_client_ms"],
                    "q2_cold_total_client_ms_post_compact": read_post_c["queries"]["q2_recent_range_agg"]["total_client_ms"],
                    "post_compact_commits_s": (
                        round(sum(b["elapsed_s"] for b in post_merge_res["batches"]), 3) if post_merge_res else None
                    ),
                    "s3_req_usd_cycle": round(s3_usd, 6),
                    "cost_curve_by_rq": cost_curve,
                }

                # Limpa storage físico do horizonte para preservar disco da VM
                set_s3_netem("off")
                set_pg_netem("off")
                cleanup_horizon_artifacts(run_id, target)

        results_out["total_wall_s"] = round(time.perf_counter() - t_start, 2)
        out_path = ROOT / "results" / f"{args.run_prefix}_{profile.name}_{args.dist}_{args.netem}.json"
        out_path.write_text(json.dumps(results_out, indent=2), encoding="utf-8")
        print(f"\n[T*] Salvo em {out_path} ({results_out['total_wall_s']}s)", flush=True)
    finally:
        set_s3_netem("off")
        set_pg_netem("off")


if __name__ == "__main__":
    main()
