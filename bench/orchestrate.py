#!/usr/bin/env python3
"""Orquestrador da VM (stdlib puro — Contrato Experimental v1.3).

Melhorias v1.3 (pós-3ª curadoria independente):
- Identidade imutável de célula (`--cell` proíbe sobrescrever scale/dist/netem/pg_netem/targets/seed_offset/init_only).
- Inspeciona exatamente os 5 containers em execução (`inspect_running_container_images()`) em vez do cache global.
- `--resume` verifica compatibilidade de código, imagens ativas, parâmetros e SHA-256 do conteúdo dos inputs
  ANTES de gerar ou sobrescrever qualquer dataset/oráculo.
- Fail-fast obrigatório na calibração de rede S3 + PG + sonda 16 MiB (ida-e-volta SHA-256) ANTES do 1º alvo
  e em toda sessão `--resume`.
- Suporte a `--init-only` para o gate discriminante `v13_full32m_init_parity` (`cp=0` de 32M nos 7 alvos).
- Descoberta de snapshot Iceberg (`--resolve-iceberg-pg`) medida no próprio processo leitor frio sob `pg_netem` ativo.
"""

from __future__ import annotations

import argparse
import json
import platform
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from bench.config import (  # noqa: E402
    ALL_TARGETS,
    CELL_MANIFESTS,
    CONTRACT_VERSION,
    DEFAULT_TARGETS,
    NETEM_HEAD_BOUNDS_MS,
    PG_NETEM_BOUNDS_MS,
    SEED,
    SPARK_TARGETS,
    TARGET_ROW_GROUP_BYTES,
    VALID_DISTS,
    get_scale,
)
from bench.provenance import (  # noqa: E402
    compute_code_fingerprint,
    compute_run_fingerprint,
    hash_running_container_images,
    inspect_running_container_images,
    verify_resume_compatibility,
)

QUERY_NAMES = ("q1_point_lookup", "q2_recent_range_agg", "q3_full_scan_agg")


def batch_suffix(dist: str, seed_offset: int) -> str:
    return dist if seed_offset == 0 else f"{dist}_s{seed_offset}"


def resolve_cli_cell_config(args: argparse.Namespace) -> dict[str, Any]:
    """Resolve parâmetros da execução garantindo que uma `--cell` oficial tenha identidade imutável."""
    if args.cell:
        overrides = []
        if args.scale is not None:
            overrides.append("--scale")
        if args.dist is not None:
            overrides.append("--dist")
        if args.netem is not None:
            overrides.append("--netem")
        if args.pg_netem is not None:
            overrides.append("--pg-netem")
        if args.targets is not None:
            overrides.append("--targets")
        if args.init_only:
            overrides.append("--init-only")
        if args.seed_offset is not None:
            overrides.append("--seed-offset")
        if overrides:
            raise ValueError(
                f"Identidade da célula '{args.cell}' é imutável; não é permitido sobrescrever {', '.join(overrides)}."
            )
        m = CELL_MANIFESTS[args.cell]
        return {
            "cell": args.cell,
            "scale": str(m["scale"]),
            "dist": str(m["dist"]),
            "netem": str(m["netem"]),
            "pg_netem": str(m["pg_netem"]),
            "targets": list(m["targets"]),  # type: ignore[arg-type]
            "init_only": bool(m["init_only"]),
            "seed_offset": int(m["seed_offset"]),  # type: ignore[arg-type]
            "run_id": args.run_id or args.cell,
        }

    if not (args.scale and args.dist and args.netem and args.run_id):
        raise ValueError("Informe --cell <nome> OU (--scale, --dist, --netem, --run-id)")
    targets = (
        [t.strip() for t in args.targets.split(",") if t.strip()]
        if args.targets
        else list(DEFAULT_TARGETS)
    )
    return {
        "cell": None,
        "scale": args.scale,
        "dist": args.dist,
        "netem": args.netem,
        "pg_netem": args.pg_netem or "off",
        "targets": targets,
        "init_only": bool(args.init_only),
        "seed_offset": int(args.seed_offset or 0),
        "run_id": args.run_id,
    }


def validate_network_calibration_or_fail(calib: dict[str, Any], netem: str, pg_netem: str) -> None:
    """Fail-fast: impede que qualquer alvo rode se a calibração S3, PG ou a sonda de 16 MiB falhar."""
    lo_ms, hi_ms = NETEM_HEAD_BOUNDS_MS[netem]
    head_ms = float(calib["head_median_ms"])
    if not (lo_ms <= head_ms <= hi_ms):
        raise RuntimeError(
            f"Calibração S3 fora da faixa para netem={netem}: HEAD={head_ms}ms (esperado [{lo_ms}, {hi_ms}] ms)"
        )

    pg_lo, pg_hi = PG_NETEM_BOUNDS_MS[pg_netem]
    pg_ms = float(calib["pg_rtt_median_ms"])
    if not (pg_lo <= pg_ms <= pg_hi):
        raise RuntimeError(
            f"Calibração PG fora da faixa para pg_netem={pg_netem}: PG={pg_ms}ms (esperado [{pg_lo}, {pg_hi}] ms)"
        )

    if calib.get("bulk_16mb_payload_reconciled") is not True:
        raise RuntimeError(f"Falha na reconciliação da sonda bulk 16 MiB: {calib}")
    if calib.get("bulk_16mb_get_sha256_match") is not True:
        raise RuntimeError(f"Falha no SHA-256 ida-e-volta da sonda bulk 16 MiB: {calib}")
    if float(calib["bulk_16mb_put_ms"]) >= 2500.0 or float(calib["bulk_16mb_get_ms"]) >= 2500.0:
        raise RuntimeError(f"Colapso TCP detectado na sonda bulk 16 MiB: {calib}")

    for key in ("s3_accounting", "bulk_16mb_s3_accounting"):
        acc = calib[key]
        if (
            acc.get("log_missing") is not False
            or acc.get("parse_errors", 1) != 0
            or acc.get("unknown_length_puts", 1) != 0
            or acc.get("http_errors_unexpected", 1) != 0
            or acc.get("http_503_count", 1) != 0
            or acc.get("total_requests", 0) <= 0
            or acc.get("log_end_offset", 0) <= acc.get("log_start_offset", 0)
        ):
            raise RuntimeError(f"Contabilização S3 inválida na calibração ({key}): {acc}")


def run_cmd(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(cmd, cwd=str(ROOT), text=True, capture_output=True)
    if check and proc.returncode != 0:
        sys.stderr.write(f"FALHA no comando: {' '.join(cmd)}\n")
        sys.stderr.write(f"STDOUT:\n{proc.stdout[-3000:]}\nSTDERR:\n{proc.stderr[-3000:]}\n")
        raise RuntimeError(f"Comando falhou com código {proc.returncode}: {' '.join(cmd)}")
    return proc


def drop_os_caches() -> None:
    run_cmd(["sudo", "-n", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches"])


def set_s3_netem(mode: str) -> None:
    if mode == "off":
        run_cmd(["docker", "compose", "exec", "-T", "s3-proxy", "/usr/local/bin/netem.sh", "off"])
    else:
        run_cmd(["docker", "compose", "exec", "-T", "s3-proxy", "/usr/local/bin/netem.sh", "on", mode])


def set_pg_netem(mode: str) -> None:
    if mode == "off":
        run_cmd(["docker", "compose", "exec", "-T", "postgres", "/usr/local/bin/netem-pg.sh", "off"])
    else:
        run_cmd(["docker", "compose", "exec", "-T", "postgres", "/usr/local/bin/netem-pg.sh", "on", mode])


def load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def run_spark_action(args_list: list[str]) -> None:
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "spark",
        "/opt/spark/bin/spark-submit",
        "--driver-memory",
        "4g",
        "--conf",
        "spark.driver.extraJavaOptions=-XX:+UseG1GC",
        "/workspace/bench/spark_ops.py",
    ]
    run_cmd(cmd + args_list)


def run_ducklake_action(args_list: list[str]) -> None:
    cmd = ["docker", "compose", "exec", "-T", "duckdb", "python3", "/workspace/bench/ducklake_ops.py"]
    run_cmd(cmd + args_list)


def run_duckdb_reader(args_list: list[str], out_rel: str) -> dict[str, Any]:
    cmd = ["docker", "compose", "exec", "-T", "duckdb", "python3", "/workspace/bench/duckdb_reader.py"]
    run_cmd(cmd + args_list + ["--out", f"/results/{out_rel}"])
    return load_json(ROOT / "results" / out_rel)


def collect_provenance(
    scale: str, run_id: str, code_fp: dict[str, Any], running_images: dict[str, Any]
) -> dict[str, Any]:
    git_sha = run_cmd(["git", "rev-parse", "HEAD"], check=False).stdout.strip() or "untracked"
    git_dirty = bool(run_cmd(["git", "status", "--porcelain"], check=False).stdout.strip())

    duck_prov = run_duckdb_reader(
        ["--scale", scale, "--run-id", run_id, "--target", "delta_cow", "--mode", "dump_provenance"],
        f"{run_id}/provenance_duckdb.json",
    )
    spark_prov_rel = f"{run_id}/provenance_spark.json"
    run_spark_action(
        ["--scale", scale, "--run-id", run_id, "--target", "delta_cow", "--action", "dump_conf", "--out", f"/results/{spark_prov_rel}"]
    )
    spark_prov = load_json(ROOT / "results" / spark_prov_rel)

    return {
        "contract_version": CONTRACT_VERSION,
        "code_sha256": code_fp["code_sha256"],
        "code_file_count": code_fp["file_count"],
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "guest_kernel": platform.release(),
        "running_container_images": running_images,
        "running_images_sha256": hash_running_container_images(running_images),
        "duckdb": duck_prov,
        "spark": spark_prov,
    }


def parquet_glob_for_target(run_id: str, target: str, bucket: str = "lakehouse-bench") -> str:
    safe_ns = run_id.replace("-", "_")
    if target.startswith("delta_"):
        return f"s3://{bucket}/runs/{run_id}/{target}/*.parquet"
    if target == "iceberg_v3_s3a":
        return f"s3://{bucket}/runs_iceberg_s3a/{safe_ns}/{target}/data/*.parquet"
    if target.startswith("iceberg_"):
        return f"s3://{bucket}/runs_iceberg/{safe_ns}/{target}/data/*.parquet"
    return f"s3://{bucket}/runs/{run_id}/{target}/main/orders/*.parquet"


def measure_checkpoint(
    scale: str,
    dist: str,
    dsuf: str,
    run_id: str,
    target: str,
    cp_label: str,
    meta_loc: str | None,
    reps: int,
    delta_mode: str,
    include_spark_read: bool,
    verify_checksum: bool,
    except_all_cp: int | None,
    audit_parquet: bool,
    compare_delta_modes: bool,
    active_file_uris: list[str] | None = None,
) -> dict[str, Any]:
    base_args = [
        "--scale", scale, "--run-id", run_id, "--target", target,
        "--dist", dist, "--batch-suffix", dsuf, "--delta-mode", delta_mode,
    ]
    if meta_loc and not target.startswith("iceberg_"):
        base_args += ["--metadata-location", meta_loc]

    # 1. LEITURA FRIA POR PROCESSO (para Iceberg, mede descoberta real no PG sob pg_netem ativo!)
    cold_queries: dict[str, Any] = {}
    cold_discovery_ms: dict[str, float] = {}
    cold_attach_ms: dict[str, float] = {}
    cold_attach_s3: dict[str, Any] = {}
    cold_checksum = None
    cold_except_all = None

    for q_idx, qname in enumerate(QUERY_NAMES):
        drop_os_caches()
        q_args = base_args + ["--mode", "cold", "--cache-mode", "off", "--queries", qname]
        if target.startswith("iceberg_"):
            q_args.append("--resolve-iceberg-pg")
        if q_idx == len(QUERY_NAMES) - 1:
            if verify_checksum:
                q_args.append("--with-checksum")
            if except_all_cp is not None:
                q_args += ["--except-all-cp", str(except_all_cp)]
        q_res = run_duckdb_reader(q_args, f"{run_id}/{target}/cp_{cp_label}_cold_{qname}.json")
        cold_queries[qname] = q_res["queries"][qname]
        cold_discovery_ms[qname] = q_res["discovery_ms"]
        cold_attach_ms[qname] = q_res["attach_ms"]
        cold_attach_s3[qname] = q_res["attach_s3"]
        if q_res.get("checksum") is not None:
            cold_checksum = q_res["checksum"]
        if q_res.get("except_all") is not None:
            cold_except_all = q_res["except_all"]

    duck_cold = {
        "action": "duckdb_read_cold_isolated",
        "target": target,
        "cache_mode": "off",
        "delta_mode": delta_mode if target.startswith("delta_") else None,
        "discovery_ms_by_query": cold_discovery_ms,
        "attach_ms_by_query": cold_attach_ms,
        "attach_s3_by_query": cold_attach_s3,
        "queries": cold_queries,
        "checksum": cold_checksum,
        "except_all": cold_except_all,
    }

    warm_base = list(base_args)
    if target.startswith("iceberg_"):
        warm_base.append("--resolve-iceberg-pg")

    # 2. LEITURA QUENTE SEM CACHE REMOTO
    duck_warm_nocache = run_duckdb_reader(
        warm_base + ["--mode", "warm", "--cache-mode", "off", "--reps", str(reps)],
        f"{run_id}/{target}/cp_{cp_label}_warm_nocache.json",
    )

    # 3. LEITURA QUENTE COM CACHE REMOTO ATIVO
    duck_warm_cached = run_duckdb_reader(
        warm_base + ["--mode", "warm", "--cache-mode", "on", "--reps", str(reps)],
        f"{run_id}/{target}/cp_{cp_label}_warm_cached.json",
    )

    entry: dict[str, Any] = {
        "checkpoint": cp_label,
        "duckdb_cold": duck_cold,
        "duckdb_warm_nocache": duck_warm_nocache,
        "duckdb_warm_cached": duck_warm_cached,
    }

    # 4. Comparativo explícito delta_scan vs. ATTACH vs. ATTACH PIN_SNAPSHOT
    if compare_delta_modes and target.startswith("delta_"):
        dm_comp: dict[str, Any] = {}
        for dm in ("scan", "attach", "attach_pin"):
            dm_args = [
                "--scale", scale, "--run-id", run_id, "--target", target,
                "--delta-mode", dm, "--mode", "warm", "--cache-mode", "off", "--reps", str(reps),
            ]
            if meta_loc:
                dm_args += ["--metadata-location", meta_loc]
            dm_comp[dm] = run_duckdb_reader(dm_args, f"{run_id}/{target}/cp_{cp_label}_deltamode_{dm}.json")
        entry["delta_reader_mode_comparison"] = dm_comp

    # 5. Auditoria física de Parquet APENAS sobre arquivos de dados VIVOS
    if audit_parquet:
        audit_cmd = [
            "--scale", scale, "--run-id", run_id, "--target", target,
            "--mode", "audit_parquet",
        ]
        if active_file_uris:
            af_rel = f"{run_id}/{target}/cp_{cp_label}_active_files.json"
            af_path = ROOT / "results" / af_rel
            af_path.parent.mkdir(parents=True, exist_ok=True)
            af_path.write_text(json.dumps(active_file_uris, indent=2), encoding="utf-8")
            audit_cmd += ["--parquet-files-json", f"/results/{af_rel}"]
        else:
            audit_cmd += ["--parquet-glob", parquet_glob_for_target(run_id, target)]
        entry["parquet_audit"] = run_duckdb_reader(
            audit_cmd,
            f"{run_id}/{target}/cp_{cp_label}_parquet_audit.json",
        )

    # 6. Leitura nativa Spark
    if include_spark_read and target in SPARK_TARGETS:
        drop_os_caches()
        spark_rel = f"{run_id}/{target}/cp_{cp_label}_spark_read.json"
        sargs = [
            "--scale", scale, "--run-id", run_id, "--target", target,
            "--action", "read", "--reps", str(reps), "--out", f"/results/{spark_rel}",
        ]
        if verify_checksum:
            sargs.append("--with-checksum")
        run_spark_action(sargs)
        entry["spark_read"] = load_json(ROOT / "results" / spark_rel)

    return entry


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cell", default=None, choices=sorted(CELL_MANIFESTS), help="Manifesto oficial imutável v1.3")
    parser.add_argument("--scale", default=None, choices=["dryrun", "full32m", "scale100m"])
    parser.add_argument("--dist", default=None, choices=VALID_DISTS)
    parser.add_argument("--netem", default=None, choices=["off", "15ms", "25ms", "30ms"])
    parser.add_argument("--pg-netem", default=None, choices=["off", "3ms", "5ms"])
    parser.add_argument("--delta-mode", default="attach_pin", choices=["scan", "attach", "attach_pin"])
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--targets", default=None)
    parser.add_argument("--seed-offset", type=int, default=None)
    parser.add_argument("--init-only", action="store_true")
    parser.add_argument("--skip-generate", action="store_true")
    parser.add_argument("--spark-reads-all", action="store_true")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    cfg = resolve_cli_cell_config(args)
    cell = cfg["cell"]
    scale = cfg["scale"]
    dist = cfg["dist"]
    netem = cfg["netem"]
    pg_netem = cfg["pg_netem"]
    targets = cfg["targets"]
    init_only = cfg["init_only"]
    seed_offset = cfg["seed_offset"]
    run_id = cfg["run_id"]
    dsuf = batch_suffix(dist, seed_offset)

    profile = get_scale(scale)
    for t in targets:
        if t not in ALL_TARGETS:
            raise ValueError(f"Target inválido: {t}")

    expected_checkpoints = ["0"] if init_only else ([str(cp) for cp in profile.checkpoints] + ["post_compact"])
    run_dir = ROOT / "results" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    summary_path = run_dir / "summary.json"
    oracle_path = ROOT / "results" / f"{profile.name}_{dsuf}" / "oracle.json"

    t_run_start = time.perf_counter()
    code_fp = compute_code_fingerprint(ROOT)
    running_images = inspect_running_container_images()
    running_images_sha = hash_running_container_images(running_images)

    try:
        set_s3_netem("off")
        set_pg_netem("off")

        # CRÍTICO (v1.3): em --resume, verificar compatibilidade ANTES de gerar/sobrescrever qualquer input!
        resuming = bool(args.resume and summary_path.exists())
        if resuming:
            if not oracle_path.exists():
                raise RuntimeError(f"--resume exige oracle.json pré-existente em {oracle_path}")
            oracle_data = load_json(oracle_path)
            run_fp = compute_run_fingerprint(
                code_sha256=code_fp["code_sha256"],
                contract_version=CONTRACT_VERSION,
                cell=cell,
                scale=profile.name,
                dist=dist,
                netem=netem,
                pg_netem=pg_netem,
                delta_mode=args.delta_mode,
                spark_reads_all=args.spark_reads_all,
                init_only=init_only,
                expected_targets=targets,
                seed=SEED,
                seed_offset=seed_offset,
                target_rg_bytes=TARGET_ROW_GROUP_BYTES,
                running_images_sha256=running_images_sha,
                oracle_summary=oracle_data,
            )
            existing_summary = load_json(summary_path)
            verify_resume_compatibility(existing_summary, run_fp)
        else:
            if not (args.skip_generate and oracle_path.exists()):
                print(f"[1/4] Gerando dataset + oráculo ({profile.name} / {dsuf})...", flush=True)
                run_cmd(
                    [
                        "docker", "compose", "exec", "-T", "duckdb", "python3",
                        "/workspace/bench/generate_dataset.py",
                        "--scale", profile.name, "--dist", dist,
                        "--seed-offset", str(seed_offset), "--skip-base-if-exists",
                    ]
                )
            oracle_data = load_json(oracle_path)
            run_fp = compute_run_fingerprint(
                code_sha256=code_fp["code_sha256"],
                contract_version=CONTRACT_VERSION,
                cell=cell,
                scale=profile.name,
                dist=dist,
                netem=netem,
                pg_netem=pg_netem,
                delta_mode=args.delta_mode,
                spark_reads_all=args.spark_reads_all,
                init_only=init_only,
                expected_targets=targets,
                seed=SEED,
                seed_offset=seed_offset,
                target_rg_bytes=TARGET_ROW_GROUP_BYTES,
                running_images_sha256=running_images_sha,
                oracle_summary=oracle_data,
            )

        # 2. Proveniência + Calibração de rede com FAIL-FAST antes do 1º alvo
        provenance = collect_provenance(profile.name, run_id, code_fp, running_images)
        set_s3_netem(netem)
        set_pg_netem(pg_netem)
        calib_ts = int(time.time())
        calib_label = f"{run_id}_netem_{netem}_pg_{pg_netem}_{calib_ts}"
        run_cmd(
            [
                "docker", "compose", "exec", "-T", "duckdb", "python3",
                "/workspace/bench/gate1_network.py", "--label", calib_label, "--iters", "20",
            ]
        )
        net_calib = load_json(ROOT / "results" / f"spike_gate1_{calib_label}.json")
        validate_network_calibration_or_fail(net_calib, netem, pg_netem)
        print(
            f"[2/4] Rede calibrada e VALIDADA (S3={netem}, PG={pg_netem}): "
            f"HEAD={net_calib['head_median_ms']}ms GET={net_calib['get_median_ms']}ms "
            f"PG={net_calib['pg_rtt_median_ms']}ms 16MB_PUT={net_calib['bulk_16mb_put_ms']}ms "
            f"reconciled={net_calib['bulk_16mb_payload_reconciled']} "
            f"pg_idle_wal_3s={net_calib['pg_idle_wal_control']['idle_wal_bytes']}B",
            flush=True,
        )

        # 3. Inicialização ou retomada do summary.json
        if resuming:
            summary = load_json(summary_path)
            summary.setdefault("resume_calibrations", []).append(net_calib)
            print(
                f"[3/4] --resume validado (run_fingerprint={run_fp[:12]}): "
                f"já concluídos = {sorted(summary.get('targets', {}).keys())}",
                flush=True,
            )
        else:
            summary = {
                "contract_version": CONTRACT_VERSION,
                "cell": cell,
                "run_id": run_id,
                "run_fingerprint": run_fp,
                "code_sha256": code_fp["code_sha256"],
                "scale": profile.name,
                "dist": dist,
                "batch_suffix": dsuf,
                "seed_offset": seed_offset,
                "netem": netem,
                "pg_netem": pg_netem,
                "delta_mode": args.delta_mode,
                "init_only": init_only,
                "spark_reads_all": args.spark_reads_all,
                "expected_targets": targets,
                "expected_checkpoints": expected_checkpoints,
                "oracle_ref": str(oracle_path.relative_to(ROOT)),
                "base_manifest_sha256": oracle_data["base_manifest_sha256"],
                "input_manifest_sha256": oracle_data["input_manifest_sha256"],
                "provenance": provenance,
                "network_calibration": net_calib,
                "resume_calibrations": [],
                "targets": {},
            }

        for target in targets:
            if resuming and target in summary.get("targets", {}):
                print(f"\n[3/4] === Target: {target} já concluído (--resume), pulando ===", flush=True)
                continue
            t_target_start = time.perf_counter()
            print(f"\n[3/4] === Target: {target} ({profile.name}/{dsuf}/S3={netem}/PG={pg_netem}) ===", flush=True)

            # Init sempre com netem OFF (fixture setup)
            set_s3_netem("off")
            set_pg_netem("off")
            init_rel = f"{run_id}/{target}/init.json"
            if target in SPARK_TARGETS:
                run_spark_action(
                    ["--scale", profile.name, "--run-id", run_id, "--target", target, "--action", "init", "--out", f"/results/{init_rel}"]
                )
            else:
                run_ducklake_action(
                    ["--scale", profile.name, "--run-id", run_id, "--target", target, "--action", "init", "--out", f"/results/{init_rel}"]
                )
            init_res = load_json(ROOT / "results" / init_rel)
            init_active_uris = init_res["active_snapshot"].pop("active_data_file_uris", None)
            meta_loc = init_res.get("metadata_location")
            print(
                f"  init OK in {init_res['elapsed_s']}s | live={init_res['active_snapshot']['active_live_data_bytes']/1e6:.2f} MB "
                f"| S3 phys={init_res['s3_inventory']['total_bytes']/1e6:.2f} MB",
                flush=True,
            )

            # Ativa o regime de rede do experimento
            set_s3_netem(netem)
            set_pg_netem(pg_netem)

            target_rec: dict[str, Any] = {
                "run_fingerprint": run_fp,
                "code_sha256": code_fp["code_sha256"],
                "init": init_res,
                "merge_segments": [],
                "checkpoints": {},
                "compaction": None,
            }

            # Checkpoint 0
            target_rec["checkpoints"]["0"] = measure_checkpoint(
                profile.name, dist, dsuf, run_id, target, "0", meta_loc, profile.read_reps,
                args.delta_mode, include_spark_read=True, verify_checksum=True,
                except_all_cp=None, audit_parquet=True, compare_delta_modes=False,
                active_file_uris=init_active_uris,
            )

            if not init_only:
                prev_cp = 0
                for cp in profile.checkpoints:
                    if cp == 0:
                        continue
                    seg_rel = f"{run_id}/{target}/merge_{prev_cp+1:03d}_{cp:03d}.json"
                    margs = [
                        "--scale", profile.name, "--run-id", run_id, "--target", target,
                        "--action", "merge", "--dist", dist, "--batch-suffix", dsuf,
                        "--from-batch", str(prev_cp + 1), "--to-batch", str(cp),
                        "--out", f"/results/{seg_rel}",
                    ]
                    if target in SPARK_TARGETS:
                        run_spark_action(margs)
                    else:
                        run_ducklake_action(margs)
                    seg_res = load_json(ROOT / "results" / seg_rel)
                    seg_active_uris = seg_res["active_snapshot"].pop("active_data_file_uris", None)
                    if seg_res.get("metadata_location"):
                        meta_loc = seg_res["metadata_location"]
                    target_rec["merge_segments"].append(seg_res)

                    seg_t = sum(b["elapsed_s"] for b in seg_res["batches"])
                    seg_vac_t = sum(b.get("cow_vacuum_s", 0.0) for b in seg_res["batches"])
                    seg_put_b = sum(b["s3_accounting"]["put_payload_bytes"] for b in seg_res["batches"])
                    seg_reqs = sum(b["s3_accounting"]["total_requests"] for b in seg_res["batches"])
                    seg_wal = sum((b.get("pg_accounting") or {}).get("wal_bytes_delta", 0) for b in seg_res["batches"])
                    act = seg_res["active_snapshot"]
                    blob_str = (
                        f"{act['active_delete_blob_bytes']/1e3:.1f}KB"
                        if act.get("active_delete_blob_bytes") is not None
                        else "N/A"
                    )
                    print(
                        f"  commits {prev_cp+1:3d}..{cp:3d}: {seg_t:6.2f}s (vac={seg_vac_t:5.2f}s) | S3 reqs={seg_reqs:6d} | "
                        f"put_payload={seg_put_b/1e6:7.2f} MB | PG_WAL={seg_wal/1e6:5.2f} MB | "
                        f"live={act['active_live_data_bytes']/1e6:7.2f} MB | dvs={act['active_delete_vectors']} "
                        f"(blob={blob_str} phys={act['active_delete_physical_bytes']/1e3:.1f}KB/{act['active_delete_physical_files']}f)",
                        flush=True,
                    )

                    is_final = cp == profile.commits
                    do_spark_read = args.spark_reads_all or (cp in (25, profile.commits))
                    do_checksum = (profile.name == "dryrun") or is_final
                    do_except_all = cp if (is_final and profile.name != "scale100m") else None
                    do_audit_pq = cp in (1, profile.commits)

                    target_rec["checkpoints"][str(cp)] = measure_checkpoint(
                        profile.name, dist, dsuf, run_id, target, str(cp), meta_loc, profile.read_reps,
                        args.delta_mode, include_spark_read=do_spark_read, verify_checksum=do_checksum,
                        except_all_cp=do_except_all, audit_parquet=do_audit_pq, compare_delta_modes=is_final,
                        active_file_uris=seg_active_uris,
                    )
                    prev_cp = cp

                # Compactação igualada por limiar
                comp_rel = f"{run_id}/{target}/compact.json"
                cargs = [
                    "--scale", profile.name, "--run-id", run_id, "--target", target,
                    "--action", "compact", "--out", f"/results/{comp_rel}",
                ]
                if target in SPARK_TARGETS:
                    run_spark_action(cargs)
                else:
                    run_ducklake_action(cargs)
                comp_res = load_json(ROOT / "results" / comp_rel)
                comp_res["active_snapshot_before"].pop("active_data_file_uris", None)
                comp_active_uris = comp_res["active_snapshot_after"].pop("active_data_file_uris", None)
                if comp_res.get("metadata_location"):
                    meta_loc = comp_res["metadata_location"]
                target_rec["compaction"] = comp_res
                print(
                    f"  compact OK in {comp_res['elapsed_s']}s | rewritten={comp_res['bytes_rewritten_s3']/1e6:.2f} MB | "
                    f"dvs {comp_res['active_delete_vectors_before']}->{comp_res['active_delete_vectors_after']} | "
                    f"files_after={comp_res['active_snapshot_after']['active_data_files']}",
                    flush=True,
                )

                # Leitura pós-compactação
                target_rec["checkpoints"]["post_compact"] = measure_checkpoint(
                    profile.name, dist, dsuf, run_id, target, "post_compact", meta_loc, profile.read_reps,
                    args.delta_mode, include_spark_read=True, verify_checksum=True,
                    except_all_cp=(profile.commits if profile.name != "scale100m" else None),
                    audit_parquet=True, compare_delta_modes=False,
                    active_file_uris=comp_active_uris,
                )

            target_rec["total_target_wall_s"] = round(time.perf_counter() - t_target_start, 2)
            summary["targets"][target] = target_rec

            summary["total_wall_s"] = round(time.perf_counter() - t_run_start, 2)
            summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

        print(f"\n[4/4] Concluído {run_id} em {summary['total_wall_s']}s -> {summary_path}", flush=True)
    finally:
        set_s3_netem("off")
        set_pg_netem("off")


if __name__ == "__main__":
    main()
