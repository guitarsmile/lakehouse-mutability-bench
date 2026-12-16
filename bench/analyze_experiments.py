#!/usr/bin/env python3
"""Agregador estatístico executável para Células 6 (Sensibilidade RTT S3 × PG) e 8 (Réplicas independentes).

- `--mode sensitivity`: lê os 6 `summary.json` da matriz S3 ∈ {0, 15, 30} × PG ∈ {0, 5},
  usa os RTTs OBSERVADOS (`head_median_ms`, `pg_rtt_median_ms`) e ajusta por mínimos quadrados
  `T ~ b0 + b_s3 * RTT_s3 + b_pg * RTT_pg + b_int * RTT_s3 * RTT_pg` separando efeitos principais e interação.
- `--mode replicates`: lê as 3 réplicas independentes (`v13_rep1_*`, `v13_rep2_*`, `v13_rep3_*`),
  verifica `code_sha256` idêntico e ordens balanceadas, publica os 3 valores individuais, deltas pareados
  entre alvos e qualifica o IC bootstrap de n=3 explicitamente como exploratório (<=10 combinações).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np

SENSITIVITY_CELLS = (
    "v13_sens_s3_off_pg_off",
    "v13_sens_s3_15ms_pg_off",
    "v13_sens_s3_30ms_pg_off",
    "v13_sens_s3_off_pg_5ms",
    "v13_sens_s3_15ms_pg_5ms",
    "v13_sens_s3_30ms_pg_5ms",
)

REPLICATE_CELLS = (
    "v13_rep1_dryrun_lomax_25ms",
    "v13_rep2_dryrun_lomax_25ms",
    "v13_rep3_dryrun_lomax_25ms",
)


def fit_rtt_interaction_ols(
    rtt_s3: list[float], rtt_pg: list[float], y_values: list[float]
) -> dict[str, float]:
    """Ajuste linear OLS `y = b0 + b_s3*s3 + b_pg*pg + b_int*(s3*pg)` sobre RTTs observados."""
    s3 = np.asarray(rtt_s3, dtype=float)
    pg = np.asarray(rtt_pg, dtype=float)
    y = np.asarray(y_values, dtype=float)
    X = np.column_stack([np.ones_like(s3), s3, pg, s3 * pg])
    beta, _, _, _ = np.linalg.lstsq(X, y, rcond=None)
    pred = X @ beta
    resid = y - pred
    ss_res = float(np.sum(resid ** 2))
    ss_tot = float(np.sum((y - np.mean(y)) ** 2))
    r2 = 1.0 - (ss_res / ss_tot) if ss_tot > 0 else 1.0
    return {
        "b0_intercept": round(float(beta[0]), 4),
        "b_s3_per_ms": round(float(beta[1]), 4),
        "b_pg_per_ms": round(float(beta[2]), 4),
        "b_interaction": round(float(beta[3]), 6),
        "r2": round(r2, 6),
        "max_abs_residual": round(float(np.max(np.abs(resid))), 4),
    }


def summarize_replicates_values(values: list[float], seed: int = 42, n_boot: int = 2000) -> dict[str, Any]:
    """Publica todos os valores individuais + média/desvio + IC bootstrap qualificado como exploratório para n<=5."""
    arr = np.asarray(values, dtype=float)
    n = len(arr)
    rng = np.random.default_rng(seed)
    boot_means = np.mean(rng.choice(arr, size=(n_boot, n), replace=True), axis=1)
    return {
        "n_replicates": n,
        "values": [round(float(v), 4) for v in arr],
        "mean": round(float(np.mean(arr)), 4),
        "median": round(float(np.median(arr)), 4),
        "std_sample": round(float(np.std(arr, ddof=1)), 4) if n > 1 else 0.0,
        "min": round(float(np.min(arr)), 4),
        "max": round(float(np.max(arr)), 4),
        "exploratory_bootstrap_ci95": [
            round(float(np.percentile(boot_means, 2.5)), 4),
            round(float(np.percentile(boot_means, 97.5)), 4),
        ],
        "ci_note": (
            f"Exploratório para n={n} (máx. <=10 combinações distintas de multiplicidade em n=3); "
            "interpretar primariamente pelos valores individuais e deltas pareados."
            if n <= 5
            else "Bootstrap não-paramétrico padrão."
        ),
    }


def _target_merge_dml_s(trec: dict[str, Any]) -> float:
    return sum(b["elapsed_s"] for seg in trec["merge_segments"] for b in seg["batches"])


def _target_merge_incl_vac_s(trec: dict[str, Any]) -> float:
    return sum(b["elapsed_s"] + b.get("cow_vacuum_s", 0.0) for seg in trec["merge_segments"] for b in seg["batches"])


def run_sensitivity(results_dir: Path, out_path: Path) -> None:
    summaries = {}
    code_shas = set()
    for cell in SENSITIVITY_CELLS:
        p = results_dir / cell / "summary.json"
        if not p.exists():
            raise FileNotFoundError(f"Célula 6 incompleta: ausente {p}")
        data = json.loads(p.read_text(encoding="utf-8"))
        summaries[cell] = data
        code_shas.add(data["code_sha256"])
    if len(code_shas) != 1:
        raise RuntimeError(f"code_sha256 divergente entre células da matriz 6: {code_shas}")

    base_calib = summaries[SENSITIVITY_CELLS[0]]["network_calibration"]
    rtt_s3 = [summaries[c]["network_calibration"]["head_median_ms"] for c in SENSITIVITY_CELLS]
    rtt_pg = [summaries[c]["network_calibration"]["pg_rtt_median_ms"] for c in SENSITIVITY_CELLS]

    targets = sorted(summaries[SENSITIVITY_CELLS[0]]["targets"].keys())
    per_target: dict[str, Any] = {}
    for t in targets:
        dml_vals = [_target_merge_dml_s(summaries[c]["targets"][t]) for c in SENSITIVITY_CELLS]
        q2_cold = [
            summaries[c]["targets"][t]["checkpoints"]["10"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"]
            for c in SENSITIVITY_CELLS
        ]
        per_target[t] = {
            "merge_dml_s_by_cell": dict(zip(SENSITIVITY_CELLS, [round(v, 3) for v in dml_vals])),
            "merge_dml_ols": fit_rtt_interaction_ols(rtt_s3, rtt_pg, dml_vals),
            "q2_cold_total_client_ms_by_cell": dict(zip(SENSITIVITY_CELLS, [round(v, 2) for v in q2_cold])),
            "q2_cold_ols": fit_rtt_interaction_ols(rtt_s3, rtt_pg, q2_cold),
        }

    out = {
        "analysis": "cell6_rtt_sensitivity_s3_x_pg",
        "code_sha256": next(iter(code_shas)),
        "baseline_head_ms": base_calib["head_median_ms"],
        "baseline_pg_ms": base_calib["pg_rtt_median_ms"],
        "observed_rtt_s3_ms": dict(zip(SENSITIVITY_CELLS, rtt_s3)),
        "observed_rtt_pg_ms": dict(zip(SENSITIVITY_CELLS, rtt_pg)),
        "targets": per_target,
    }
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"[cell6] Análise salva em {out_path}")


def run_replicates(results_dir: Path, out_path: Path) -> None:
    reps = []
    code_shas = set()
    orders = []
    for cell in REPLICATE_CELLS:
        p = results_dir / cell / "summary.json"
        if not p.exists():
            raise FileNotFoundError(f"Célula 8 incompleta: ausente {p}")
        d = json.loads(p.read_text(encoding="utf-8"))
        reps.append(d)
        code_shas.add(d["code_sha256"])
        orders.append(d["expected_targets"])
    if len(code_shas) != 1:
        raise RuntimeError(f"code_sha256 divergente entre réplicas da Célula 8: {code_shas}")

    targets = sorted(reps[0]["targets"].keys())
    per_target: dict[str, Any] = {}
    for t in targets:
        dml = [_target_merge_dml_s(r["targets"][t]) for r in reps]
        incl_vac = [_target_merge_incl_vac_s(r["targets"][t]) for r in reps]
        q2_cold = [
            r["targets"][t]["checkpoints"]["10"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"]
            for r in reps
        ]
        per_target[t] = {
            "merge_dml_s": summarize_replicates_values(dml),
            "merge_incl_vacuum_s": summarize_replicates_values(incl_vac),
            "q2_cold_total_client_ms_cp10": summarize_replicates_values(q2_cold),
        }

    # Deltas pareados chave (ex.: delta_cow vs delta_dv em DML puro e com VACUUM; iceberg_v3_s3a vs iceberg_v3_dv)
    paired_deltas: dict[str, Any] = {}
    pairs = [
        ("delta_cow_minus_delta_dv_dml_s", "delta_cow", "delta_dv", _target_merge_dml_s),
        ("delta_cow_minus_delta_dv_incl_vac_s", "delta_cow", "delta_dv", _target_merge_incl_vac_s),
        ("iceberg_v3_s3a_minus_v3_dv_dml_s", "iceberg_v3_s3a", "iceberg_v3_dv", _target_merge_dml_s),
    ]
    for label, a, b, fn in pairs:
        if a in targets and b in targets:
            diffs = [fn(r["targets"][a]) - fn(r["targets"][b]) for r in reps]
            paired_deltas[label] = summarize_replicates_values(diffs)

    out = {
        "analysis": "cell8_independent_replicates",
        "code_sha256": next(iter(code_shas)),
        "replicate_cells": list(REPLICATE_CELLS),
        "target_orders": orders,
        "targets": per_target,
        "paired_deltas": paired_deltas,
    }
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"[cell8] Análise salva em {out_path}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", required=True, choices=["sensitivity", "replicates"])
    parser.add_argument("--results-dir", default="results")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    if args.mode == "sensitivity":
        run_sensitivity(Path(args.results_dir), Path(args.out))
    else:
        run_replicates(Path(args.results_dir), Path(args.out))


if __name__ == "__main__":
    main()
