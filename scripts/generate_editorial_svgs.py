#!/usr/bin/env python3
"""Deterministic generator for the 6 bilingual editorial SVGs and Open Graph PNGs (Contract v1.3).

Lives in `scripts/` (outside `TRACKED_GLOBS`) to preserve the frozen `code_sha256`
(`1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`).
Reads certified JSON summaries and raw `access.jsonl.gz` logs from `results/`, verifies
frozen provenance, and writes `01`..`06` (`*-en.svg`, `*-pt.svg`) + `og-en.png` / `og-pt.png`.
"""

from __future__ import annotations

import argparse
import gzip
import html
import json
import math
import shutil
import subprocess
import tempfile
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
FROZEN_CODE_SHA256 = "1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f"

FONT_SANS = "Inter, 'Liberation Sans', system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif"
FONT_MONO = "'JetBrains Mono', 'DejaVu Sans Mono', ui-monospace, SFMono-Regular, Menlo, monospace"

# Paleta do design system danielafonso.dev
BG = "#0b1220"
CARD = "#131c2e"
CARD_DARK = "#0f172a"
BORDER = "#22304a"
GRID = "#1e293b"
TXT = "#e6edf7"
TXT_SOFT = "#cbd5e1"
MUTED = "#94a3b8"
CYAN = "#38bdf8"
GREEN = "#34d399"
AMBER = "#fbbf24"
ROSE = "#f87171"
VIOLET = "#a78bfa"
SLATE = "#64748b"


def esc(s: str) -> str:
    return html.escape(s, quote=True)


def fmt_num(val: float, decimals: int = 1, lang: str = "en") -> str:
    s = f"{val:,.{decimals}f}"
    if lang == "pt":
        s = s.replace(",", "_").replace(".", ",").replace("_", ".")
    return s


def fmt_int(val: int, lang: str = "en") -> str:
    s = f"{int(val):,d}"
    return s.replace(",", ".") if lang == "pt" else s


def fmt_x(val: float, decimals: int = 2, lang: str = "en") -> str:
    return f"{fmt_num(val, decimals, lang)}×"


def fmt_mb_or_gb(bytes_val: float, lang: str = "en") -> str:
    mb = bytes_val / 1e6
    if mb >= 1000.0:
        return f"{fmt_num(mb / 1000.0, 2, lang)} GB"
    return f"{fmt_num(mb, 1, lang)} MB"


def fmt_k(val: int, lang: str = "en") -> str:
    if val >= 1_000_000:
        return f"{fmt_num(val / 1e6, 2, lang)}M"
    if val >= 10_000:
        return f"{fmt_num(val / 1e3, 1, lang)}k"
    return fmt_int(val, lang)


def yao_exact(n: int, k: int, m: int, num_files: int) -> float:
    if m <= 0:
        return 0.0
    if m > n - k:
        return float(num_files)
    log_p0 = (
        math.lgamma(n - k + 1)
        + math.lgamma(n - m + 1)
        - math.lgamma(n + 1)
        - math.lgamma(n - k - m + 1)
    )
    return num_files * (1.0 - math.exp(log_p0))


def extract_c3_wire_forensics(results_dir: Path, c3: dict[str, Any]) -> dict[str, Any]:
    """Extrai métricas forenses de DV Read Amplification e linha do tempo de Q2 diretamente do access.jsonl.gz."""
    gz_path = results_dir / "v13_full32m_lomax_25ms" / "access.jsonl.gz"
    if not gz_path.exists():
        raise FileNotFoundError(f"Log HTTP bruto obrigatório da C3 ausente: {gz_path}")
    raw_bytes = gzip.decompress(gz_path.read_bytes())

    def slice_recs(acc: dict[str, Any]) -> list[dict[str, Any]]:
        s, e = int(acc["log_start_offset"]), int(acc["log_end_offset"])
        if e <= s:
            return []
        return [
            json.loads(ln)
            for ln in raw_bytes[s:e].decode("utf-8", errors="replace").splitlines()
            if ln.strip()
        ]

    specs = [
        ("spark_iceberg_s3fileio", "iceberg_v3_dv", "spark", ".puffin"),
        ("duckdb_iceberg_httpfs", "iceberg_v3_dv", "duckdb", ".puffin"),
        ("duckdb_ducklake_puffin", "ducklake_puffin", "duckdb", ".puffin"),
        ("spark_iceberg_s3a", "iceberg_v3_s3a", "spark", ".puffin"),
        ("spark_delta_s3a", "delta_dv", "spark", ".bin"),
        ("duckdb_delta_kernel", "delta_dv", "duckdb", ".bin"),
    ]
    stacks: dict[str, dict[str, Any]] = {}
    for key, target, engine, dv_ext in specs:
        td = c3["targets"][target]
        asnap = td["merge_segments"][-1]["active_snapshot"]
        cp100 = td["checkpoints"]["100"]
        if engine == "spark":
            q2 = cp100["spark_read"]["queries"]["q2_recent_range_agg"]
            q2_ms = float(q2["cold_ms"])
        else:
            q2 = cp100["duckdb_cold"]["queries"]["q2_recent_range_agg"]
            q2_ms = float(q2["total_client_ms"])
        recs = slice_recs(q2["cold_s3"])
        dv_gets = [r for r in recs if r["method"] == "GET" and urlsplit(r["uri"]).path.endswith(dv_ext)]
        dv_heads = [r for r in recs if r["method"] == "HEAD" and urlsplit(r["uri"]).path.endswith(dv_ext)]
        uniq_keys = {urlsplit(r["uri"]).path for r in dv_gets}
        st_set = sorted({int(r["status"]) for r in dv_gets})
        dv_bytes = sum(int(r["body_bytes"]) for r in dv_gets if int(r["status"]) < 400)
        phys_b = int(asnap["active_delete_physical_bytes"])
        stacks[key] = {
            "active_dvs": int(asnap["active_delete_vectors"]),
            "active_phys_files": int(asnap["active_delete_physical_files"]),
            "active_phys_bytes": phys_b,
            "dv_gets": len(dv_gets),
            "dv_heads": len(dv_heads),
            "distinct_keys": len(uniq_keys),
            "http_status": st_set[0] if len(st_set) == 1 else st_set,
            "dv_bytes": dv_bytes,
            "req_amp": len(dv_gets) / max(1, len(uniq_keys)),
            "payload_amp": dv_bytes / max(1, phys_b),
            "q2_ms": q2_ms,
        }

    # Linha do tempo segundo a segundo da Q2 fria do delta_dv no DuckDB (90 s)
    ddv_q2 = c3["targets"]["delta_dv"]["checkpoints"]["100"]["duckdb_cold"]["queries"]["q2_recent_range_agg"]
    q2_recs = slice_recs(ddv_q2["cold_s3"])
    t0 = datetime.fromisoformat(q2_recs[0]["ts"]).timestamp()
    t1 = datetime.fromisoformat(q2_recs[-1]["ts"]).timestamp()
    max_sec = int(t1 - t0)
    sec_counts = Counter(int(datetime.fromisoformat(r["ts"]).timestamp() - t0) for r in q2_recs)
    max_zero_gap = 0
    cur_gap = 0
    for s in range(max_sec + 1):
        if sec_counts[s] == 0:
            cur_gap += 1
            max_zero_gap = max(max_zero_gap, cur_gap)
        else:
            cur_gap = 0

    # 9 janelas de 10 s: [0..9], [10..19], ..., [70..79], [80..max_sec]
    bin_by_10s = [0] * 9
    pq_by_10s = [0] * 9
    other_by_10s = [0] * 9
    resume_206_ms = 0.0
    resume_206_sec = 85
    for r in q2_recs:
        rel_s = int(datetime.fromisoformat(r["ts"]).timestamp() - t0)
        b_idx = min(8, max(0, rel_s // 10))
        path = urlsplit(r["uri"]).path
        if path.endswith(".bin") and r["method"] == "GET":
            bin_by_10s[b_idx] += 1
        elif path.endswith(".parquet"):
            pq_by_10s[b_idx] += 1
        else:
            other_by_10s[b_idx] += 1
        if path.endswith("00000000000000000101.json") and int(r["status"]) == 206:
            resume_206_ms = float(r["duration_s"]) * 1000.0
            resume_206_sec = rel_s

    spark_cow_q2_ms = float(
        c3["targets"]["delta_cow"]["checkpoints"]["100"]["spark_read"]["queries"]["q2_recent_range_agg"]["cold_ms"]
    )
    return {
        "stacks": stacks,
        "q2_timeline": {
            "max_sec": max_sec,
            "max_zero_gap_s": max_zero_gap,
            "bin_by_10s": bin_by_10s,
            "pq_by_10s": pq_by_10s,
            "other_by_10s": other_by_10s,
            "resume_206_ms": resume_206_ms,
            "resume_206_sec": resume_206_sec,
            "total_reqs": len(q2_recs),
        },
        "spark_cow_q2_ms": spark_cow_q2_ms,
    }


def load_certified_data(results_dir: Path) -> dict[str, Any]:
    files = {
        "sweep": results_dir / "occupancy_sweep_32m_v13.json",
        "dr_lomax_0": results_dir / "v13_dryrun_lomax_0ms" / "summary.json",
        "dr_lomax_25": results_dir / "v13_dryrun_lomax_25ms" / "summary.json",
        "c1": results_dir / "v13_full32m_uniform_0ms" / "summary.json",
        "c2": results_dir / "v13_full32m_lomax_0ms" / "summary.json",
        "c3": results_dir / "v13_full32m_lomax_25ms" / "summary.json",
    }
    data: dict[str, Any] = {}
    for key, path in files.items():
        if not path.exists():
            raise FileNotFoundError(f"Artefato obrigatório ausente: {path}")
        obj = json.loads(path.read_text(encoding="utf-8"))
        sha = obj.get("code_sha256")
        if sha != FROZEN_CODE_SHA256:
            raise ValueError(f"code_sha256 divergente em {path}: {sha} != {FROZEN_CODE_SHA256}")
        data[key] = obj
    data["c3_forensics"] = extract_c3_wire_forensics(results_dir, data["c3"])
    return data


def target_dml_metrics(summary: dict[str, Any], target: str, max_batch: int | None = None) -> dict[str, Any]:
    tr = summary["targets"][target]
    dml_s = 0.0
    vac_s = 0.0
    cdc_load_s = 0.0
    dml_tx_s = 0.0
    reqs = 0
    vac_reqs = 0
    pg_wal = 0
    by_ext = {".parquet": 0, ".bin": 0, ".puffin": 0, ".json": 0, ".avro": 0, "other": 0}
    for seg in tr["merge_segments"]:
        for b in seg["batches"]:
            if max_batch is not None and int(b["batch"]) > max_batch:
                continue
            dml_s += float(b["elapsed_s"])
            vac_s += float(b.get("cow_vacuum_s", 0.0))
            cdc_load_s += float(b.get("cdc_load_s", 0.0))
            dml_tx_s += float(b.get("dml_tx_s", 0.0))
            s3 = b["s3_accounting"]
            reqs += int(s3["total_requests"])
            for k in by_ext:
                by_ext[k] += int(s3["put_bytes_by_ext"].get(k, 0))
            if b.get("cow_vacuum_s3"):
                vac_reqs += int(b["cow_vacuum_s3"]["total_requests"])
            pg = b.get("pg_accounting") or {}
            pg_wal += int(pg.get("wal_bytes_delta", 0))
    put_total = sum(by_ext.values())
    dv_bytes = by_ext[".bin"] + by_ext[".puffin"]
    meta_bytes = by_ext[".json"] + by_ext[".avro"] + by_ext["other"]
    comp_pg = tr["compaction"].get("pg_accounting") or {}
    return {
        "dml_s": dml_s,
        "vac_s": vac_s,
        "total_s": dml_s + vac_s,
        "cdc_load_s": cdc_load_s,
        "dml_tx_s": dml_tx_s,
        "reqs": reqs,
        "vac_reqs": vac_reqs,
        "pg_wal": pg_wal,
        "comp_pg_wal": int(comp_pg.get("wal_bytes_delta", 0)),
        "put_total": put_total,
        "put_parquet": by_ext[".parquet"],
        "put_dv": dv_bytes,
        "put_meta": meta_bytes,
        "compact_s": float(tr["compaction"]["elapsed_s"]),
    }


def svg_header(w: int, h: int, aria: str, title: str, subtitle: str) -> str:
    return f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{esc(aria)}">
  <defs>
    <radialGradient id="g-cyan" cx="10%" cy="6%" r="55%">
      <stop offset="0%" stop-color="{CYAN}" stop-opacity="0.14"/>
      <stop offset="100%" stop-color="{CYAN}" stop-opacity="0"/>
    </radialGradient>
    <radialGradient id="g-green" cx="90%" cy="92%" r="50%">
      <stop offset="0%" stop-color="{GREEN}" stop-opacity="0.11"/>
      <stop offset="100%" stop-color="{GREEN}" stop-opacity="0"/>
    </radialGradient>
  </defs>
  <rect width="{w}" height="{h}" rx="14" fill="{BG}"/>
  <rect width="{w}" height="{h}" rx="14" fill="url(#g-cyan)"/>
  <rect width="{w}" height="{h}" rx="14" fill="url(#g-green)"/>
  <rect x="0.75" y="0.75" width="{w - 1.5}" height="{h - 1.5}" rx="13.5" fill="none" stroke="{GRID}" stroke-width="1.5"/>
  <text x="26" y="36" fill="{TXT}" font-family="{FONT_SANS}" font-size="18.5" font-weight="700" letter-spacing="-0.3">{esc(title)}</text>
  <text x="26" y="56" fill="{MUTED}" font-family="{FONT_MONO}" font-size="10.8">{esc(subtitle)}</text>
"""


# ---------------------------------------------------------------------------
# SVG 1 — O Abismo da Ocupação (Yao Exato & Banda Monte Carlo nas Fronteiras Reais)
# ---------------------------------------------------------------------------
def build_svg1(data: dict[str, Any], lang: str) -> str:
    sw = data["sweep"]
    pts = sw["points"]
    uni = [p for p in pts if p["dist"] == "uniform"]
    lom = [p for p in pts if p["dist"] == "lomax_recency"]
    u_20 = [p for p in uni if p["rows_requested"] == 64000][0]
    l_20 = [p for p in lom if p["rows_requested"] == 64000][0]
    u_64 = [p for p in uni if p["rows_requested"] == 64][0]
    ratio = u_20["put_payload_bytes"] / l_20["put_payload_bytes"]
    l20_row_amp = (l_20["rows_copied"] + l_20["rows_updated"]) / l_20["rows_updated"]

    if lang == "en":
        title = "The Occupancy Cliff: Why Spatial Locality Beats Churn Rate (p)"
        sub = "32M rows · 64 Zstd Parquet files (1,568 MB, SI 10⁶ B) · 1 Delta CoW MERGE · 11/11 deterministic match on snapshot bounds"
        aria = "Occupancy cliff comparing uniform vs Lomax recency file rewrites across churn rates"
        y_label = "Files rewritten (out of 64)"
        x_label = "Rows updated in a single MERGE (log scale · churn p%)"
        leg_uni = "Uniform (measured) + exact Yao (1977)"
        leg_lom = "Lomax recency (measured) + Monte Carlo p05–p95 band"
        leg_cap = "Equal-partition 12.5% ceiling (8 files)"
        c1_t = "64 RANDOM ROWS (p = 0.0002%)"
        c1_l1 = f"{u_64['files_rewritten']}/64 files rewritten ({fmt_num(u_64['put_payload_bytes']/1e6, 1, lang)} MB)"
        c1_l2 = f"Row write amp: {fmt_num(u_64['row_write_amplification'], 0, lang)}×"
        c1_l3 = f"Exact Yao: {fmt_num(u_64['theory_equal_partitions']['expected_files_hit'], 2, lang)} ± {fmt_num(u_64['theory_equal_partitions']['std_files'], 2, lang)} files"
        c2_t = "SAME p = 0.2% (64,000 ROWS)"
        c2_l1 = f"Uniform: 64/64 files · {fmt_num(u_20['put_payload_bytes']/1e6, 1, lang)} MB"
        c2_l2 = f"Lomax:   9/64 files  · {fmt_num(l_20['put_payload_bytes']/1e6, 1, lang)} MB"
        c2_l3 = f"Ratio: {fmt_x(ratio, 2, lang)} less PUT · Lomax {fmt_num(l20_row_amp, 1, lang)}× rows"
        c3_t = "WHY 9 FILES BEAT THE 8-FILE IDEAL"
        c3_l1 = "Equal-size partition theory saturates at 8.00."
        c3_l2 = "repartitionByRange shifts real file bounds;"
        c3_l3 = "Monte Carlo on real bounds predicts 9.00 [9–9]."
        callout_9 = "9/64 (real bounds)"
    else:
        title = "O Abismo da Ocupação: Por Que a Localidade Vence a Taxa de Churn (p)"
        sub = "32M linhas · 64 arquivos Parquet Zstd (1.568 MB, SI 10⁶ B) · 1 MERGE Delta CoW · 11/11 validação determinística nas fronteiras"
        aria = "Abismo da ocupação comparando reescrita de arquivos em distribuição uniforme vs Lomax"
        y_label = "Arquivos reescritos (de 64)"
        x_label = "Linhas alteradas em 1 MERGE (escala log · churn p%)"
        leg_uni = "Uniforme (medido) + Yao exato (1977)"
        leg_lom = "Lomax recência (medido) + banda Monte Carlo p05–p95"
        leg_cap = "Teto ideal de 12,5% em partições iguais (8 arq.)"
        c1_t = "64 LINHAS ALEATÓRIAS (p = 0,0002%)"
        c1_l1 = f"{u_64['files_rewritten']}/64 arquivos reescritos ({fmt_num(u_64['put_payload_bytes']/1e6, 1, lang)} MB)"
        c1_l2 = f"Amplificação de linhas: {fmt_num(u_64['row_write_amplification'], 0, lang)}×"
        c1_l3 = f"Yao exato: {fmt_num(u_64['theory_equal_partitions']['expected_files_hit'], 2, lang)} ± {fmt_num(u_64['theory_equal_partitions']['std_files'], 2, lang)} arq."
        c2_t = "MESMO p = 0,2% (64.000 LINHAS)"
        c2_l1 = f"Uniforme: 64/64 arq. · {fmt_num(u_20['put_payload_bytes']/1e6, 1, lang)} MB"
        c2_l2 = f"Lomax:    9/64 arq.  · {fmt_num(l_20['put_payload_bytes']/1e6, 1, lang)} MB"
        c2_l3 = f"Razão: {fmt_x(ratio, 2, lang)} menos PUT · Lomax {fmt_num(l20_row_amp, 1, lang)}×"
        c3_t = "POR QUE 9 ARQUIVOS PASSAM DE 8"
        c3_l1 = "A teoria de partições iguais satura em 8,00."
        c3_l2 = "repartitionByRange desloca fronteiras reais;"
        c3_l3 = "Monte Carlo nas fronteiras reais prevê 9,00 [9–9]."
        callout_9 = "9/64 (fronteiras reais)"

    w, h = 920, 504
    out = [svg_header(w, h, aria, title, sub)]

    # Main plot card
    out.append(f'  <rect x="24" y="72" width="592" height="408" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')

    # Legend inside top of plot card
    out.append(f'  <circle cx="48" cy="95" r="4.5" fill="{ROSE}"/>')
    out.append(f'  <line x1="38" y1="95" x2="58" y2="95" stroke="{ROSE}" stroke-width="2"/>')
    out.append(f'  <text x="65" y="99" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.8" font-weight="600">{esc(leg_uni)}</text>')

    out.append(f'  <rect x="38" y="109" width="20" height="8" rx="2" fill="{GREEN}" fill-opacity="0.22" stroke="{GREEN}" stroke-width="1"/>')
    out.append(f'  <text x="65" y="117" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.8" font-weight="600">{esc(leg_lom)}</text>')

    out.append(f'  <line x1="365" y1="95" x2="387" y2="95" stroke="{AMBER}" stroke-width="1.5" stroke-dasharray="4 3"/>')
    out.append(f'  <text x="394" y="99" fill="{AMBER}" font-family="{FONT_SANS}" font-size="10.2">{esc(leg_cap)}</text>')

    # Plot coordinates
    px0, px1 = 84.0, 588.0
    py0, py1 = 140.0, 412.0
    xmin_l, xmax_l = math.log10(45.0), math.log10(110_000.0)

    def sx(m: float) -> float:
        return px0 + (math.log10(m) - xmin_l) / (xmax_l - xmin_l) * (px1 - px0)

    def sy(f: float) -> float:
        return py1 - (f / 68.0) * (py1 - py0)

    # Horizontal gridlines
    for yv in (0, 16, 32, 48, 64):
        yy = sy(yv)
        out.append(f'  <line x1="{px0:.1f}" y1="{yy:.1f}" x2="{px1:.1f}" y2="{yy:.1f}" stroke="{GRID}" stroke-width="1"/>')
        out.append(f'  <text x="{px0 - 10:.1f}" y="{yy + 4:.1f}" text-anchor="end" fill="{MUTED}" font-family="{FONT_MONO}" font-size="10.5">{yv}</text>')

    # 8-file ideal ceiling line
    y8 = sy(8.0)
    out.append(f'  <line x1="{px0:.1f}" y1="{y8:.1f}" x2="{px1:.1f}" y2="{y8:.1f}" stroke="{AMBER}" stroke-opacity="0.65" stroke-width="1.3" stroke-dasharray="4 3"/>')

    # Vertical ticks for m
    ticks = [(64, "64", "0.0002%"), (160, "160", "0.0005%"), (640, "640", "0.002%"), (6400, "6.4k", "0.02%"), (64000, "64k", "0.2%")]
    for mv, lbl, plbl in ticks:
        xx = sx(mv)
        if lang == "pt":
            lbl = lbl.replace(".", ",")
            plbl = plbl.replace(".", ",")
        out.append(f'  <line x1="{xx:.1f}" y1="{py0:.1f}" x2="{xx:.1f}" y2="{py1:.1f}" stroke="{GRID}" stroke-width="1" stroke-dasharray="2 4"/>')
        out.append(f'  <text x="{xx:.1f}" y="{py1 + 17:.1f}" text-anchor="middle" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="10.2" font-weight="600">{lbl}</text>')
        out.append(f'  <text x="{xx:.1f}" y="{py1 + 31:.1f}" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.2">{plbl}</text>')

    # Axis titles
    out.append(f'  <text x="{(px0 + px1)/2:.1f}" y="{py1 + 52:.1f}" text-anchor="middle" fill="{MUTED}" font-family="{FONT_SANS}" font-size="11">{esc(x_label)}</text>')
    out.append(f'  <text x="40" y="{(py0 + py1)/2:.1f}" text-anchor="middle" fill="{MUTED}" font-family="{FONT_SANS}" font-size="11" transform="rotate(-90 40 {(py0 + py1)/2:.1f})">{esc(y_label)}</text>')

    # Exact Yao theoretical curve (dense smooth path)
    yao_pts = []
    for i in range(60):
        lm = math.log10(64.0) + i / 59.0 * (math.log10(64000.0) - math.log10(64.0))
        mv = max(1, int(round(10 ** lm)))
        yv = yao_exact(32_000_000, 500_000, mv, 64)
        yao_pts.append(f"{sx(mv):.1f},{sy(yv):.1f}")
    out.append(f'  <polyline points="{" ".join(yao_pts)}" fill="none" stroke="{ROSE}" stroke-width="2.4" stroke-opacity="0.88"/>')

    # Measured uniform points
    for pt in uni:
        cx, cy = sx(pt["rows_requested"]), sy(pt["files_rewritten"])
        out.append(f'  <circle cx="{cx:.1f}" cy="{cy:.1f}" r="5" fill="{ROSE}" stroke="{BG}" stroke-width="1.5"/>')
    # Non-overlapping labels on key uniform points
    out.append(f'  <text x="{sx(64) + 9:.1f}" y="{sy(41) + 4:.1f}" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10.5" font-weight="700">41/64</text>')
    out.append(f'  <text x="{sx(160) + 9:.1f}" y="{sy(57) + 12:.1f}" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10.2">57</text>')
    out.append(f'  <text x="{sx(320) - 4:.1f}" y="{sy(63) - 10:.1f}" text-anchor="middle" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10.2">63</text>')
    out.append(f'  <text x="{sx(64000):.1f}" y="{sy(64) - 10:.1f}" text-anchor="middle" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10.8" font-weight="700">64/64</text>')

    # Lomax Monte Carlo p05-p95 band
    upper = [(sx(pt["rows_requested"]), sy(pt["monte_carlo_real_bounds"]["p95_files"])) for pt in lom]
    lower = [(sx(pt["rows_requested"]), sy(pt["monte_carlo_real_bounds"]["p05_files"])) for pt in reversed(lom)]
    poly_pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in upper + lower)
    out.append(f'  <polygon points="{poly_pts}" fill="{GREEN}" fill-opacity="0.22" stroke="{GREEN}" stroke-opacity="0.45" stroke-width="1"/>')

    # Lomax measured line + markers
    lom_line = " ".join(f"{sx(pt['rows_requested']):.1f},{sy(pt['files_rewritten']):.1f}" for pt in lom)
    out.append(f'  <polyline points="{lom_line}" fill="none" stroke="{GREEN}" stroke-width="2.4"/>')
    for pt in lom:
        cx, cy = sx(pt["rows_requested"]), sy(pt["files_rewritten"])
        out.append(f'  <circle cx="{cx:.1f}" cy="{cy:.1f}" r="5" fill="{GREEN}" stroke="{BG}" stroke-width="1.5"/>')
    out.append(f'  <text x="{sx(160):.1f}" y="{sy(7) - 12:.1f}" text-anchor="middle" fill="{GREEN}" font-family="{FONT_MONO}" font-size="10.2" font-weight="700">7</text>')
    out.append(f'  <text x="{sx(640):.1f}" y="{sy(8) - 12:.1f}" text-anchor="middle" fill="{GREEN}" font-family="{FONT_MONO}" font-size="10.2" font-weight="700">8</text>')
    out.append(f'  <text x="{sx(64000) - 8:.1f}" y="{sy(9) - 14:.1f}" text-anchor="end" fill="{GREEN}" font-family="{FONT_MONO}" font-size="10.5" font-weight="700">{esc(callout_9)}</text>')

    # Vertical callout bracket at m=64000 showing 7.06x
    bx = sx(64000)
    y_top, y_bot = sy(64) + 10, sy(9) - 10
    ymid = (y_top + y_bot) / 2.0
    out.append(f'  <line x1="{bx:.1f}" y1="{y_top:.1f}" x2="{bx:.1f}" y2="{y_bot:.1f}" stroke="{CYAN}" stroke-width="1.8" stroke-dasharray="4 3"/>')
    out.append(f'  <rect x="{bx - 56:.1f}" y="{ymid - 19:.1f}" width="112" height="38" rx="8" fill="#0d233a" stroke="{CYAN}" stroke-width="1.4"/>')
    out.append(f'  <text x="{bx:.1f}" y="{ymid - 2:.1f}" text-anchor="middle" fill="{CYAN}" font-family="{FONT_MONO}" font-size="14" font-weight="700">{fmt_x(ratio, 2, lang)}</text>')
    lbl_diff = "less PUT bytes" if lang == "en" else "menos PUT"
    out.append(f'  <text x="{bx:.1f}" y="{ymid + 13:.1f}" text-anchor="middle" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="9.5">{esc(lbl_diff)}</text>')

    # Right callout stack (3 cards)
    rx, rw = 632, 264
    # Card 1
    out.append(f'  <rect x="{rx}" y="72" width="{rw}" height="122" rx="12" fill="{CARD}" stroke="rgba(248,113,113,0.42)" stroke-width="1.3"/>')
    out.append(f'  <text x="{rx + 16}" y="96" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10" font-weight="700">{esc(c1_t)}</text>')
    out.append(f'  <text x="{rx + 16}" y="122" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.2" font-weight="700">{esc(c1_l1)}</text>')
    out.append(f'  <text x="{rx + 16}" y="148" fill="{AMBER}" font-family="{FONT_MONO}" font-size="11.5" font-weight="700">{esc(c1_l2)}</text>')
    out.append(f'  <text x="{rx + 16}" y="174" fill="{MUTED}" font-family="{FONT_MONO}" font-size="10.2">{esc(c1_l3)}</text>')

    # Card 2
    out.append(f'  <rect x="{rx}" y="208" width="{rw}" height="136" rx="12" fill="#0d233a" stroke="rgba(56,189,248,0.52)" stroke-width="1.4"/>')
    out.append(f'  <text x="{rx + 16}" y="232" fill="{CYAN}" font-family="{FONT_MONO}" font-size="10" font-weight="700">{esc(c2_t)}</text>')
    out.append(f'  <text x="{rx + 16}" y="258" fill="{ROSE}" font-family="{FONT_MONO}" font-size="11.2" font-weight="700">{esc(c2_l1)}</text>')
    out.append(f'  <text x="{rx + 16}" y="282" fill="{GREEN}" font-family="{FONT_MONO}" font-size="11.2" font-weight="700">{esc(c2_l2)}</text>')
    out.append(f'  <line x1="{rx + 16}" y1="296" x2="{rx + rw - 16}" y2="296" stroke="{BORDER}"/>')
    out.append(f'  <text x="{rx + 16}" y="316" fill="{TXT}" font-family="{FONT_SANS}" font-size="10.5" font-weight="600">{esc(c2_l3)}</text>')
    out.append(f'  <text x="{rx + 16}" y="332" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5">1,648.8 / 233.5 MB = {fmt_num(ratio, 4, lang)}×</text>' if lang == "en" else f'  <text x="{rx + 16}" y="332" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5">1.648,8 / 233,5 MB = {fmt_num(ratio, 4, lang)}×</text>')

    # Card 3
    out.append(f'  <rect x="{rx}" y="358" width="{rw}" height="122" rx="12" fill="{CARD}" stroke="rgba(52,211,153,0.40)" stroke-width="1.3"/>')
    out.append(f'  <text x="{rx + 16}" y="382" fill="{GREEN}" font-family="{FONT_MONO}" font-size="9.8" font-weight="700">{esc(c3_t)}</text>')
    out.append(f'  <text x="{rx + 16}" y="408" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.4">{esc(c3_l1)}</text>')
    out.append(f'  <text x="{rx + 16}" y="430" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.4">{esc(c3_l2)}</text>')
    out.append(f'  <text x="{rx + 16}" y="452" fill="{GREEN}" font-family="{FONT_SANS}" font-size="10.4" font-weight="600">{esc(c3_l3)}</text>')

    out.append("</svg>\n")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# SVG 2 — Onde o Custo Realmente Mora (Tráfego PUT × Reqs S3 × PG WAL / Estoque)
# ---------------------------------------------------------------------------
def build_svg2(data: dict[str, Any], lang: str) -> str:
    targets = [
        ("delta_cow", "Delta CoW"),
        ("delta_dv", "Delta DV"),
        ("iceberg_v2_mor", "Iceberg v2 MoR"),
        ("iceberg_v3_dv", "Iceberg v3 DV"),
        ("iceberg_v3_s3a", "Iceberg v3 S3A"),
        ("ducklake_puffin", "DuckLake Puffin"),
        ("ducklake_inline", "DuckLake Inline"),
    ]
    m_c1 = {t: target_dml_metrics(data["c1"], t) for t, _ in targets}
    m_c2 = {t: target_dml_metrics(data["c2"], t) for t, _ in targets}

    # Inventory & PG details directly from JSON
    c1_dl_inv = data["c1"]["targets"]["ducklake_puffin"]["compaction"]["before_s3"]
    c1_dl_tot = c1_dl_inv["total_bytes"]
    c1_dl_puf = c1_dl_inv["by_ext"][".puffin"]["bytes"]
    c1_dl_puf_cnt = c1_dl_inv["by_ext"][".puffin"]["count"]

    c1_inl_cp = data["c1"]["targets"]["ducklake_inline"]["merge_segments"][-1]["batches"][-1]["pg_accounting"]
    c2_inl_cp = data["c2"]["targets"]["ducklake_inline"]["merge_segments"][-1]["batches"][-1]["pg_accounting"]

    if lang == "en":
        title = "Where Mutability Cost Actually Lives (32M × 100 Commits, 0 ms)"
        sub = "Distinguishing S3 PUT payload by extension, S3 DML requests, historical S3 stock, and PostgreSQL global WAL"
        aria = "Comparison of S3 PUT traffic, S3 requests, historical stock, and PostgreSQL WAL across 7 targets"
        p1_t = "A. S3 PUT Payload Traffic by Extension (log scale · MB / GB)"
        c1_lbl = "C1 Uniform (0 ms)"
        c2_lbl = "C2 Lomax Recency (0 ms)"
        leg_pq = ".parquet"
        leg_dv = ".bin / .puffin (DVs)"
        leg_meta = "meta + .other"
        p2_t = "B. S3 DML Requests"
        p3_t = "C. What S3 PUTs Hide (Stock & PostgreSQL)"
        h1_t = "DUCKLAKE INLINE — '0 S3 PUT' MOVES TO POSTGRES"
        h1_b1 = f"PG WAL: {fmt_mb_or_gb(m_c1['ducklake_inline']['pg_wal'], lang)} (C1) · {fmt_mb_or_gb(m_c2['ducklake_inline']['pg_wal'], lang)} (C2) + {fmt_mb_or_gb(m_c2['ducklake_inline']['comp_pg_wal'], lang)} flush"
        h1_b2 = f"5.12M versions ({fmt_mb_or_gb(c2_inl_cp['inlined_data_table_bytes_after'], lang)}): 970k live + 4.15M snapshot history in C2"
        h1_b3 = f"Retains 1.26 GB post-flush (0 rows) · compact {fmt_num(m_c1['ducklake_inline']['compact_s'], 1, lang)}s / {fmt_num(m_c2['ducklake_inline']['compact_s'], 1, lang)}s"
        h2_t = "DUCKLAKE PUFFIN (EXP. DVs, INLINING=0)"
        h2_b1 = f"C1 PUT .puffin: {fmt_mb_or_gb(m_c1['ducklake_puffin']['put_dv'], lang)} ({fmt_x(m_c1['ducklake_puffin']['put_dv']/m_c1['iceberg_v3_dv']['put_dv'], 1, lang)} Iceberg v3; ~2× DELETE+UPDATE)"
        h2_b2 = f"C1 stored: {fmt_mb_or_gb(c1_dl_puf, lang)} ({fmt_int(c1_dl_puf_cnt, lang)} multi-snapshot .puffin up to 6.6 MB)"
        h3_t = "DV CONTAINER PACKING & S3A CONNECTOR CONTROL"
        h3_b1 = "C2 active DVs: Iceberg v3 109 in 1 Puffin (1.23 MB) · Delta 703 in 4 .bin (7.45 MB)"
        h3_b2 = "S3FileIO → S3A adds +48.7% reqs (C1) / +39.4% reqs (C2), same bytes"
    else:
        title = "Onde o Custo da Mutabilidade Realmente Mora (32M × 100 Commits, 0 ms)"
        sub = "Distinguindo tráfego PUT S3 por extensão, requisições DML S3, estoque histórico S3 e WAL global PostgreSQL"
        aria = "Comparação de tráfego PUT S3, requisições S3, estoque histórico e WAL PostgreSQL nos 7 alvos"
        p1_t = "A. Tráfego PUT no S3 por Extensão (escala log · MB / GB)"
        c1_lbl = "C1 Uniforme (0 ms)"
        c2_lbl = "C2 Lomax Recência (0 ms)"
        leg_pq = ".parquet"
        leg_dv = ".bin / .puffin (DVs)"
        leg_meta = "meta + .other"
        p2_t = "B. Requisições DML S3"
        p3_t = "C. O Que o PUT S3 Esconde (Estoque & PostgreSQL)"
        h1_t = "DUCKLAKE INLINE — '0 PUT NO S3' VAI PARA O POSTGRES"
        h1_b1 = f"WAL PG: {fmt_mb_or_gb(m_c1['ducklake_inline']['pg_wal'], lang)} (C1) · {fmt_mb_or_gb(m_c2['ducklake_inline']['pg_wal'], lang)} (C2) + {fmt_mb_or_gb(m_c2['ducklake_inline']['comp_pg_wal'], lang)} flush"
        h1_b2 = f"5,12M versões ({fmt_mb_or_gb(c2_inl_cp['inlined_data_table_bytes_after'], lang)}): 970k vivas + 4,15M histórico lógico na C2"
        h1_b3 = f"Retém 1,26 GB pós-flush (0 linhas) · compact {fmt_num(m_c1['ducklake_inline']['compact_s'], 1, lang)}s / {fmt_num(m_c2['ducklake_inline']['compact_s'], 1, lang)}s"
        h2_t = "DUCKLAKE PUFFIN (DVs EXP., INLINING=0)"
        h2_b1 = f"C1 PUT .puffin: {fmt_mb_or_gb(m_c1['ducklake_puffin']['put_dv'], lang)} ({fmt_x(m_c1['ducklake_puffin']['put_dv']/m_c1['iceberg_v3_dv']['put_dv'], 1, lang)} Iceberg v3; ~2× DELETE+UPDATE)"
        h2_b2 = f"Estoque S3 C1: {fmt_mb_or_gb(c1_dl_puf, lang)} ({fmt_int(c1_dl_puf_cnt, lang)} .puffin multi-snapshot até 6,6 MB)"
        h3_t = "AGRUPAMENTO DE DVs & CONTROLE S3A"
        h3_b1 = "C2 ativos: Iceberg v3 109 em 1 Puffin (1,23 MB) · Delta 703 em 4 .bin (7,45 MB)"
        h3_b2 = "S3FileIO → S3A eleva +48,7% reqs (C1) / +39,4% reqs (C2), mesmos bytes"

    w, h = 920, 588
    out = [svg_header(w, h, aria, title, sub)]

    # Top card A
    out.append(f'  <rect x="24" y="70" width="872" height="248" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="94" fill="{TXT}" font-family="{FONT_SANS}" font-size="13" font-weight="700">{esc(p1_t)}</text>')

    # Legend top-right of Card A
    lx = 535
    for col, lb, dx in [(CYAN, leg_pq, 0), (AMBER, leg_dv, 95), (VIOLET, leg_meta, 240)]:
        out.append(f'  <rect x="{lx + dx}" y="84" width="10" height="10" rx="2.5" fill="{col}"/>')
        out.append(f'  <text x="{lx + dx + 15}" y="93" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="10">{esc(lb)}</text>')

    # Two sub-columns inside Card A: C1 (left) and C2 (right)
    max_log = math.log10(200_000.0)  # 200 GB in MB

    def put_bar_w(bytes_v: int, max_w: float) -> float:
        mb = bytes_v / 1e6
        if mb <= 0.0:
            return 0.0
        # log10(mb + 1) mapped cleanly over [0, log10(200001)]
        return max(4.0, (math.log10(mb + 1.0) / max_log) * max_w)

    for col_idx, (col_lbl, metrics, x_off) in enumerate([(c1_lbl, m_c1, 40), (c2_lbl, m_c2, 476)]):
        out.append(f'  <text x="{x_off + 110}" y="114" fill="{CYAN if col_idx == 0 else GREEN}" font-family="{FONT_MONO}" font-size="10.8" font-weight="700">{esc(col_lbl)}</text>')
        bar_x = x_off + 110
        bar_max = 228.0
        # Reference ticks (100 MB, 1 GB, 10 GB, 100 GB)
        for ref_mb, rlbl in [(100, "100M"), (1000, "1G"), (10000, "10G"), (100000, "100G")]:
            rx_g = bar_x + (math.log10(ref_mb + 1.0) / max_log) * bar_max
            out.append(f'  <line x1="{rx_g:.1f}" y1="122" x2="{rx_g:.1f}" y2="296" stroke="{GRID}" stroke-width="1"/>')
            out.append(f'  <text x="{rx_g:.1f}" y="309" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.8">{rlbl}</text>')

        for i, (tkey, tlbl) in enumerate(targets):
            ry = 128 + i * 24
            mm = metrics[tkey]
            tot = mm["put_total"]
            bw = put_bar_w(tot, bar_max)
            out.append(f'  <text x="{bar_x - 8}" y="{ry + 12}" text-anchor="end" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.8" font-weight="600">{esc(tlbl)}</text>')
            out.append(f'  <rect x="{bar_x}" y="{ry + 2}" width="{bar_max:.1f}" height="13" rx="3" fill="{CARD_DARK}"/>')
            if tot > 0:
                pq_w = bw * (mm["put_parquet"] / tot)
                dv_w = bw * (mm["put_dv"] / tot)
                mt_w = max(0.0, bw - pq_w - dv_w)
                cur = float(bar_x)
                if pq_w > 0.4:
                    out.append(f'  <rect x="{cur:.1f}" y="{ry + 2}" width="{pq_w:.1f}" height="13" rx="2" fill="{CYAN}"/>')
                    cur += pq_w
                if dv_w > 0.4:
                    out.append(f'  <rect x="{cur:.1f}" y="{ry + 2}" width="{dv_w:.1f}" height="13" rx="2" fill="{AMBER}"/>')
                    cur += dv_w
                if mt_w > 0.4:
                    out.append(f'  <rect x="{cur:.1f}" y="{ry + 2}" width="{mt_w:.1f}" height="13" rx="2" fill="{VIOLET}"/>')
            val_txt = "0.0 MB" if (tot == 0 and lang == "en") else ("0,0 MB" if tot == 0 else fmt_mb_or_gb(tot, lang))
            val_col = VIOLET if tkey == "ducklake_inline" else (AMBER if tkey == "ducklake_puffin" else TXT)
            out.append(f'  <text x="{bar_x + bw + 6:.1f}" y="{ry + 12}" fill="{val_col}" font-family="{FONT_MONO}" font-size="10" font-weight="700">{esc(val_txt)}</text>')

    # Bottom Left Card B: S3 DML Requests
    out.append(f'  <rect x="24" y="332" width="428" height="236" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="356" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.8" font-weight="700">{esc(p2_t)}</text>')
    out.append(f'  <rect x="292" y="346" width="9" height="9" rx="2" fill="{CYAN}"/>')
    out.append(f'  <text x="305" y="354" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5">C1</text>')
    out.append(f'  <rect x="336" y="346" width="9" height="9" rx="2" fill="{GREEN}"/>')
    out.append(f'  <text x="349" y="354" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5">C2</text>')
    out.append(f'  <text x="378" y="354" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.8">(log)</text>')

    req_bx = 148
    req_bw = 216.0
    max_rlog = math.log10(2_000_000.0)
    for i, (tkey, tlbl) in enumerate(targets):
        ry = 372 + i * 27
        r1 = m_c1[tkey]["reqs"]
        r2 = m_c2[tkey]["reqs"]
        w1 = max(3.0, (math.log10(max(10, r1)) / max_rlog) * req_bw)
        w2 = max(3.0, (math.log10(max(10, r2)) / max_rlog) * req_bw)
        c1_bar = ROSE if tkey == "delta_dv" else CYAN
        c2_bar = AMBER if tkey == "delta_dv" else GREEN
        out.append(f'  <text x="{req_bx - 8}" y="{ry + 14}" text-anchor="end" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.5" font-weight="600">{esc(tlbl)}</text>')
        out.append(f'  <rect x="{req_bx}" y="{ry + 2}" width="{w1:.1f}" height="7.5" rx="2" fill="{c1_bar}"/>')
        out.append(f'  <rect x="{req_bx}" y="{ry + 11}" width="{w2:.1f}" height="7.5" rx="2" fill="{c2_bar}"/>')
        txt_r = f"{fmt_k(r1, lang)} / {fmt_k(r2, lang)}"
        out.append(f'  <text x="{req_bx + max(w1, w2) + 6:.1f}" y="{ry + 14}" fill="{ROSE if tkey == "delta_dv" else TXT_SOFT}" font-family="{FONT_MONO}" font-size="9.4" font-weight="700">{esc(txt_r)}</text>')

    # Bottom Right Card C: Hidden costs (PG WAL + Stock + Iceberg v3)
    out.append(f'  <rect x="468" y="332" width="428" height="236" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="484" y="356" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.8" font-weight="700">{esc(p3_t)}</text>')

    # Sub-box 1: Inline PG
    out.append(f'  <rect x="482" y="368" width="400" height="72" rx="8" fill="rgba(167,139,250,0.09)" stroke="rgba(167,139,250,0.38)" stroke-width="1"/>')
    out.append(f'  <text x="494" y="384" fill="{VIOLET}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700">{esc(h1_t)}</text>')
    out.append(f'  <text x="494" y="401" fill="{TXT}" font-family="{FONT_MONO}" font-size="9.8" font-weight="700">{esc(h1_b1)}</text>')
    out.append(f'  <text x="494" y="416" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.2">{esc(h1_b2)}</text>')
    out.append(f'  <text x="494" y="431" fill="{MUTED}" font-family="{FONT_SANS}" font-size="10">{esc(h1_b3)}</text>')

    # Sub-box 2: DuckLake Puffin
    out.append(f'  <rect x="482" y="448" width="400" height="54" rx="8" fill="rgba(251,191,36,0.09)" stroke="rgba(251,191,36,0.36)" stroke-width="1"/>')
    out.append(f'  <text x="494" y="464" fill="{AMBER}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700">{esc(h2_t)}</text>')
    out.append(f'  <text x="494" y="480" fill="{TXT}" font-family="{FONT_MONO}" font-size="9.8" font-weight="700">{esc(h2_b1)}</text>')
    out.append(f'  <text x="494" y="495" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.1">{esc(h2_b2)}</text>')

    # Sub-box 3: Iceberg v3 + S3A
    out.append(f'  <rect x="482" y="510" width="400" height="48" rx="8" fill="rgba(56,189,248,0.09)" stroke="rgba(56,189,248,0.34)" stroke-width="1"/>')
    out.append(f'  <text x="494" y="525" fill="{CYAN}" font-family="{FONT_MONO}" font-size="9.4" font-weight="700">{esc(h3_t)}</text>')
    out.append(f'  <text x="494" y="540" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10">{esc(h3_b1)}</text>')
    out.append(f'  <text x="494" y="553" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.6">{esc(h3_b2)}</text>')

    out.append("</svg>\n")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# SVG 3 — A Curva da Dívida (0 → 100 commits) e Recuperação Pós-Compactação
# ---------------------------------------------------------------------------
def build_svg3(data: dict[str, Any], lang: str) -> str:
    cps = ["0", "1", "5", "10", "25", "50", "100", "post_compact"]
    cp_labels = ["0", "1", "5", "10", "25", "50", "100", "PC"]
    series_spec = [
        ("delta_dv", "Delta DV", ROSE),
        ("ducklake_puffin", "DuckLake Puffin", AMBER),
        ("ducklake_inline", "DuckLake Inline", VIOLET),
        ("iceberg_v3_dv", "Iceberg v3 DV", CYAN),
        ("delta_cow", "Delta CoW", GREEN),
    ]

    def get_q2(cell_key: str, t: str) -> list[float]:
        tr = data[cell_key]["targets"][t]
        return [float(tr["checkpoints"][cp]["duckdb_cold"]["queries"]["q2_recent_range_agg"]["total_client_ms"]) for cp in cps]

    c2_s = {t: get_q2("c2", t) for t, _, _ in series_spec}
    c3_s = {t: get_q2("c3", t) for t, _, _ in series_spec}

    # Exact compaction times & bytes rewritten in C3 + physical retention post-REORG
    comp_targets = ("delta_cow", "ducklake_puffin", "iceberg_v3_dv", "iceberg_v2_mor", "delta_dv", "ducklake_inline")
    c3_comp = {t: float(data["c3"]["targets"][t]["compaction"]["elapsed_s"]) for t in comp_targets}
    c3_comp_mb = {t: float(data["c3"]["targets"][t]["compaction"]["s3_accounting"]["put_payload_bytes"]) / 1e6 for t in comp_targets}
    ddv_comp = data["c3"]["targets"]["delta_dv"]["compaction"]
    ddv_after_bin = ddv_comp["after_s3"]["by_ext"][".bin"]
    ddv_after_pq = ddv_comp["after_s3"]["by_ext"][".parquet"]
    ddv_act_after = ddv_comp["active_snapshot_after"]
    obs_pq_cnt = int(ddv_after_pq["count"]) - int(ddv_act_after["active_data_files"])
    obs_pq_mb = (int(ddv_after_pq["bytes"]) - int(ddv_act_after["active_live_data_bytes"])) / 1e6

    if lang == "en":
        title = "The Read-Debt Curve (0 → 100 Commits) & Compaction Recovery"
        sub = "Cold DuckDB 2.0.1 Q2 (total_client_ms, 1 fresh process/query, cache='none') · 32M lomax_recency · ordinal checkpoints"
        aria = "Cold Q2 read latency trajectory across 100 commits and post-compaction recovery at 0 ms and 25 ms"
        lp_t = "A. C2 — 0 ms S3 RTT (linear scale, ms)"
        rp_t = "B. C3 — 25 ms S3 RTT (log scale, ms → s)"
        x_ord = "Commit checkpoints (ordinal spacing · PC = post-compaction)"
        foot_note = "Iceberg v2 MoR & v3 S3A closely track Iceberg v3 DV (743/749 ms @100 in C2; 1,261/1,378 ms in C3)."
        comp_hdr = "COMPACTION TIME & PAYLOAD REWRITTEN IN C3 (25 ms — NATIVE OPERATIONS):"
        comp_line = (
            f"CoW {fmt_num(c3_comp['delta_cow'], 1, lang)}s ({fmt_num(c3_comp_mb['delta_cow'], 0, lang)} MB) · "
            f"DL Puffin {fmt_num(c3_comp['ducklake_puffin'], 1, lang)}s ({fmt_num(c3_comp_mb['ducklake_puffin'], 0, lang)} MB) · "
            f"Iceberg v3 {fmt_num(c3_comp['iceberg_v3_dv'], 1, lang)}s ({fmt_num(c3_comp_mb['iceberg_v3_dv'], 0, lang)} MB, {fmt_x(c3_comp['iceberg_v2_mor']/c3_comp['iceberg_v3_dv'], 2, lang)} vs v2) · "
            f"Delta REORG {fmt_num(c3_comp['delta_dv'], 1, lang)}s ({fmt_num(c3_comp_mb['delta_dv'], 0, lang)} MB) · "
            f"Inline {fmt_num(c3_comp['ducklake_inline'], 1, lang)}s ({fmt_num(c3_comp_mb['ducklake_inline'], 0, lang)} MB)"
        )
        warn_t = "READ RECOVERY ≠ PHYSICAL DELETION (LGPD / GDPR):"
        warn_b1 = "REORG APPLY (PURGE) cuts active DVs 703 → 0 and Q2 86.7× (89.7 s → 1.035 s), but does not erase files:"
        warn_b2 = (
            f"S3 retains {obs_pq_cnt} unreferenced .parquet files ({fmt_num(obs_pq_mb, 1, lang)} MB holding deleted rows) + "
            f"{ddv_after_bin['count']} .bin bitmaps ({fmt_num(ddv_after_bin['bytes']/1e6, 1, lang)} MB) until VACUUM."
        )
    else:
        title = "A Curva da Dívida de Leitura (0 → 100 Commits) e Recuperação Pós-Compactação"
        sub = "Q2 fria no DuckDB 2.0.1 (total_client_ms, 1 processo/query, cache='none') · 32M lomax_recency · checkpoints ordinais"
        aria = "Evolução da latência Q2 fria ao longo de 100 commits e recuperação pós-compactação em 0 ms e 25 ms"
        lp_t = "A. C2 — 0 ms S3 RTT (escala linear, ms)"
        rp_t = "B. C3 — 25 ms S3 RTT (escala log, ms → s)"
        x_ord = "Checkpoints de commit (espaçamento ordinal · PC = pós-compactação)"
        foot_note = "Iceberg v2 MoR e v3 S3A acompanham de perto o Iceberg v3 DV (743/749 ms @100 na C2; 1.261/1.378 ms na C3)."
        comp_hdr = "TEMPO E PAYLOAD REESCRITO NA COMPACTAÇÃO DA C3 (25 ms — OPERAÇÕES NATIVAS):"
        comp_line = (
            f"CoW {fmt_num(c3_comp['delta_cow'], 1, lang)}s ({fmt_num(c3_comp_mb['delta_cow'], 0, lang)} MB) · "
            f"DL Puffin {fmt_num(c3_comp['ducklake_puffin'], 1, lang)}s ({fmt_num(c3_comp_mb['ducklake_puffin'], 0, lang)} MB) · "
            f"Iceberg v3 {fmt_num(c3_comp['iceberg_v3_dv'], 1, lang)}s ({fmt_num(c3_comp_mb['iceberg_v3_dv'], 0, lang)} MB, {fmt_x(c3_comp['iceberg_v2_mor']/c3_comp['iceberg_v3_dv'], 2, lang)} vs v2) · "
            f"Delta REORG {fmt_num(c3_comp['delta_dv'], 1, lang)}s ({fmt_num(c3_comp_mb['delta_dv'], 0, lang)} MB) · "
            f"Inline {fmt_num(c3_comp['ducklake_inline'], 1, lang)}s ({fmt_num(c3_comp_mb['ducklake_inline'], 0, lang)} MB)"
        )
        warn_t = "RECUPERAÇÃO DE LEITURA ≠ ELIMINAÇÃO FÍSICA (LGPD / GDPR):"
        warn_b1 = "REORG APPLY (PURGE) zera os 703 DVs ativos e derruba Q2 em 86,7× (89,7 s → 1,035 s), mas não apaga objetos:"
        warn_b2 = (
            f"O S3 retém {obs_pq_cnt} .parquet obsoletos ({fmt_num(obs_pq_mb, 1, lang)} MB c/ linhas deletadas) + "
            f"{ddv_after_bin['count']} bitmaps .bin ({fmt_num(ddv_after_bin['bytes']/1e6, 1, lang)} MB) até o VACUUM."
        )

    w, h = 920, 568
    out = [svg_header(w, h, aria, title, sub)]

    # Global legend strip
    out.append(f'  <rect x="24" y="68" width="872" height="30" rx="8" fill="{CARD}" stroke="{BORDER}" stroke-width="1"/>')
    lx = 40
    for _, lbl, col in series_spec:
        out.append(f'  <line x1="{lx}" y1="83" x2="{lx + 18}" y2="83" stroke="{col}" stroke-width="2.6"/>')
        out.append(f'  <circle cx="{lx + 9}" cy="83" r="3.5" fill="{col}"/>')
        out.append(f'  <text x="{lx + 24}" y="87" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="11" font-weight="600">{esc(lbl)}</text>')
        lx += 168

    # Panel A (Left): C2 linear
    out.append(f'  <rect x="24" y="108" width="428" height="296" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="131" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.5" font-weight="700">{esc(lp_t)}</text>')

    ax0, ax1 = 76.0, 412.0
    ay0, ay1 = 148.0, 358.0

    def sx_a(idx: int) -> float:
        return ax0 + (idx / (len(cps) - 1)) * (ax1 - ax0)

    def sy_a(ms: float) -> float:
        return ay1 - (ms / 3700.0) * (ay1 - ay0)

    for yv in (0, 1000, 2000, 3000):
        yy = sy_a(yv)
        out.append(f'  <line x1="{ax0:.1f}" y1="{yy:.1f}" x2="{ax1:.1f}" y2="{yy:.1f}" stroke="{GRID}" stroke-width="1"/>')
        out.append(f'  <text x="{ax0 - 8:.1f}" y="{yy + 3.5:.1f}" text-anchor="end" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5">{fmt_int(yv, lang)}</text>')

    # Separator before PC
    sep_a = (sx_a(6) + sx_a(7)) / 2.0
    out.append(f'  <line x1="{sep_a:.1f}" y1="{ay0:.1f}" x2="{sep_a:.1f}" y2="{ay1:.1f}" stroke="{SLATE}" stroke-width="1.2" stroke-dasharray="3 3"/>')

    for i, cpl in enumerate(cp_labels):
        xx = sx_a(i)
        out.append(f'  <text x="{xx:.1f}" y="{ay1 + 17:.1f}" text-anchor="middle" fill="{CYAN if cpl == "PC" else MUTED}" font-family="{FONT_MONO}" font-size="9.8" font-weight="{"700" if cpl == "PC" else "400"}">{cpl}</text>')
    out.append(f'  <text x="{(ax0 + ax1) / 2.0:.1f}" y="{ay1 + 34:.1f}" text-anchor="middle" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.3">{esc(x_ord)}</text>')

    for t, _, col in series_spec:
        vals = c2_s[t]
        pts_str = " ".join(f"{sx_a(i):.1f},{sy_a(v):.1f}" for i, v in enumerate(vals))
        out.append(f'  <polyline points="{pts_str}" fill="none" stroke="{col}" stroke-width="2.2"/>')
        for i, v in enumerate(vals):
            out.append(f'  <circle cx="{sx_a(i):.1f}" cy="{sy_a(v):.1f}" r="3.4" fill="{col}" stroke="{CARD}" stroke-width="1"/>')

    # Clean non-overlapping labels in Panel A
    out.append(f'  <text x="{sx_a(6) - 8:.1f}" y="{sy_a(c2_s["delta_dv"][6]) - 7:.1f}" text-anchor="end" fill="{ROSE}" font-family="{FONT_MONO}" font-size="9.8" font-weight="700">{fmt_num(c2_s["delta_dv"][6]/1000, 2, lang)} s</text>')
    out.append(f'  <rect x="{sx_a(6) - 48:.1f}" y="{sy_a(c2_s["ducklake_puffin"][6]) - 22:.1f}" width="42" height="14" rx="3" fill="{CARD}" fill-opacity="0.88"/>')
    out.append(f'  <text x="{sx_a(6) - 8:.1f}" y="{sy_a(c2_s["ducklake_puffin"][6]) - 11:.1f}" text-anchor="end" fill="{AMBER}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700">{fmt_num(c2_s["ducklake_puffin"][6]/1000, 2, lang)} s</text>')
    out.append(f'  <text x="{sx_a(6) - 8:.1f}" y="{sy_a(c2_s["iceberg_v3_dv"][6]) - 8:.1f}" text-anchor="end" fill="{CYAN}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700">800 ms</text>')
    out.append(f'  <text x="{sx_a(6) - 8:.1f}" y="{sy_a(c2_s["delta_cow"][6]) + 13:.1f}" text-anchor="end" fill="{GREEN}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700">287 ms</text>')
    out.append(f'  <text x="{sx_a(7) + 6:.1f}" y="{sy_a(c2_s["ducklake_inline"][7]) + 3:.1f}" text-anchor="start" fill="{VIOLET}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">{fmt_num(c2_s["ducklake_inline"][7]/1000, 2, lang)} s</text>')

    # Panel B (Right): C3 log10
    out.append(f'  <rect x="468" y="108" width="428" height="296" rx="12" fill="{CARD}" stroke="rgba(248,113,113,0.38)" stroke-width="1.3"/>')
    out.append(f'  <text x="484" y="131" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.5" font-weight="700">{esc(rp_t)}</text>')

    bx0, bx1 = 524.0, 836.0
    by0, by1 = 148.0, 358.0
    ymin_l, ymax_l = math.log10(250.0), math.log10(130_000.0)

    def sx_b(idx: int) -> float:
        return bx0 + (idx / (len(cps) - 1)) * (bx1 - bx0)

    def sy_b(ms: float) -> float:
        return by1 - (math.log10(max(250.0, ms)) - ymin_l) / (ymax_l - ymin_l) * (by1 - by0)

    for yv, ylbl in [(300, "0.3s"), (1000, "1s"), (3000, "3s"), (10000, "10s"), (30000, "30s"), (100000, "100s")]:
        yy = sy_b(yv)
        if lang == "pt":
            ylbl = ylbl.replace(".", ",")
        out.append(f'  <line x1="{bx0:.1f}" y1="{yy:.1f}" x2="{bx1:.1f}" y2="{yy:.1f}" stroke="{GRID}" stroke-width="1"/>')
        out.append(f'  <text x="{bx0 - 8:.1f}" y="{yy + 3.5:.1f}" text-anchor="end" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5">{ylbl}</text>')

    sep_b = (sx_b(6) + sx_b(7)) / 2.0
    out.append(f'  <line x1="{sep_b:.1f}" y1="{by0:.1f}" x2="{sep_b:.1f}" y2="{by1:.1f}" stroke="{SLATE}" stroke-width="1.2" stroke-dasharray="3 3"/>')

    for i, cpl in enumerate(cp_labels):
        xx = sx_b(i)
        out.append(f'  <text x="{xx:.1f}" y="{by1 + 17:.1f}" text-anchor="middle" fill="{CYAN if cpl == "PC" else MUTED}" font-family="{FONT_MONO}" font-size="9.8" font-weight="{"700" if cpl == "PC" else "400"}">{cpl}</text>')
    out.append(f'  <text x="{(bx0 + bx1) / 2.0:.1f}" y="{by1 + 34:.1f}" text-anchor="middle" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.3">{esc(x_ord)}</text>')

    for t, _, col in series_spec:
        vals = c3_s[t]
        pts_str = " ".join(f"{sx_b(i):.1f},{sy_b(v):.1f}" for i, v in enumerate(vals))
        out.append(f'  <polyline points="{pts_str}" fill="none" stroke="{col}" stroke-width="2.2"/>')
        for i, v in enumerate(vals):
            out.append(f'  <circle cx="{sx_b(i):.1f}" cy="{sy_b(v):.1f}" r="3.4" fill="{col}" stroke="{CARD}" stroke-width="1"/>')

    # Clean non-overlapping labels in Panel B
    out.append(f'  <text x="{sx_b(6) - 6:.1f}" y="{sy_b(c3_s["delta_dv"][6]) - 7:.1f}" text-anchor="end" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10.2" font-weight="700">{fmt_num(c3_s["delta_dv"][6]/1000, 1, lang)} s (104× CoW)</text>')
    out.append(f'  <text x="{sx_b(7) + 7:.1f}" y="{sy_b(c3_s["delta_dv"][7]) + 3:.1f}" text-anchor="start" fill="{ROSE}" font-family="{FONT_MONO}" font-size="9.4" font-weight="700">{fmt_num(c3_s["delta_dv"][7]/1000, 3, lang)} s</text>')
    out.append(f'  <text x="{sx_b(6) - 6:.1f}" y="{sy_b(c3_s["ducklake_puffin"][6]) - 7:.1f}" text-anchor="end" fill="{AMBER}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">{fmt_num(c3_s["ducklake_puffin"][6]/1000, 2, lang)} s</text>')
    out.append(f'  <text x="{sx_b(7) + 7:.1f}" y="{sy_b(c3_s["ducklake_puffin"][7]) + 3:.1f}" text-anchor="start" fill="{AMBER}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">380 ms</text>')
    out.append(f'  <text x="{sx_b(6) - 6:.1f}" y="{sy_b(c3_s["iceberg_v3_dv"][6]) - 7:.1f}" text-anchor="end" fill="{CYAN}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">1.41 s</text>' if lang == "en" else f'  <text x="{sx_b(6) - 6:.1f}" y="{sy_b(c3_s["iceberg_v3_dv"][6]) - 7:.1f}" text-anchor="end" fill="{CYAN}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">1,41 s</text>')
    out.append(f'  <text x="{sx_b(6) - 6:.1f}" y="{sy_b(c3_s["delta_cow"][6]) + 13:.1f}" text-anchor="end" fill="{GREEN}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">861 ms</text>')

    # Shared full-width footnote cleanly centered between panels and bottom strip
    out.append(f'  <text x="460" y="420" text-anchor="middle" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.8">{esc(foot_note)}</text>')

    # Bottom compaction + LGPD strip
    out.append(f'  <rect x="24" y="431" width="872" height="122" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="452" fill="{CYAN}" font-family="{FONT_MONO}" font-size="9.6" font-weight="700">{esc(comp_hdr)}</text>')
    out.append(f'  <text x="40" y="470" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="9.6">{esc(comp_line)}</text>')
    out.append(f'  <rect x="38" y="481" width="844" height="58" rx="8" fill="rgba(251,191,36,0.10)" stroke="rgba(251,191,36,0.42)" stroke-width="1.1"/>')
    out.append(f'  <text x="50" y="497" fill="{AMBER}" font-family="{FONT_MONO}" font-size="9.6" font-weight="700">{esc(warn_t)}</text>')
    out.append(f'  <text x="50" y="513" fill="{TXT}" font-family="{FONT_SANS}" font-size="10.0">{esc(warn_b1)}</text>')
    out.append(f'  <text x="50" y="529" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.0">{esc(warn_b2)}</text>')

    out.append("</svg>\n")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# SVG 4 — Sensibilidade ao Atraso S3 (C2 0 ms vs C3 25 ms + S3A + 2M/32M + Q3 vs Q1/Q2)
# ---------------------------------------------------------------------------
def build_svg4(data: dict[str, Any], lang: str) -> str:
    targets = [
        ("delta_cow", "Delta CoW (+VAC)"),
        ("delta_dv", "Delta DV"),
        ("iceberg_v2_mor", "Iceberg v2 MoR"),
        ("iceberg_v3_dv", "Iceberg v3 S3FileIO"),
        ("iceberg_v3_s3a", "Iceberg v3 S3A"),
        ("ducklake_puffin", "DuckLake Puffin"),
        ("ducklake_inline", "DuckLake Inline"),
    ]
    m2 = {t: target_dml_metrics(data["c2"], t) for t, _ in targets}
    m3 = {t: target_dml_metrics(data["c3"], t) for t, _ in targets}

    # Progression 2M@10, 32M@10, 32M@100 under 25 ms
    dr_cow = target_dml_metrics(data["dr_lomax_25"], "delta_cow")
    dr_dv = target_dml_metrics(data["dr_lomax_25"], "delta_dv")
    c3_10_cow = target_dml_metrics(data["c3"], "delta_cow", max_batch=10)
    c3_10_dv = target_dml_metrics(data["c3"], "delta_dv", max_batch=10)
    c3_100_cow = m3["delta_cow"]
    c3_100_dv = m3["delta_dv"]

    # Delta DV cp=100 Q1/Q2/Q3 warm pinned (C3)
    cp100 = data["c3"]["targets"]["delta_dv"]["checkpoints"]["100"]
    q_cold = [cp100["duckdb_cold"]["queries"][q]["total_client_ms"] for q in ("q1_point_lookup", "q2_recent_range_agg", "q3_full_scan_agg")]
    q_wn = [cp100["duckdb_warm_nocache"]["queries"][q]["warm_median_ms"] for q in ("q1_point_lookup", "q2_recent_range_agg", "q3_full_scan_agg")]
    q_wc = [cp100["duckdb_warm_cached"]["queries"][q]["warm_median_ms"] for q in ("q1_point_lookup", "q2_recent_range_agg", "q3_full_scan_agg")]

    s3a_pct = (m3["iceberg_v3_s3a"]["total_s"] / m3["iceberg_v3_dv"]["total_s"] - 1.0) * 100.0
    v3_save = (1.0 - m3["iceberg_v3_dv"]["total_s"] / m3["iceberg_v2_mor"]["total_s"]) * 100.0

    if lang == "en":
        title = "25 ms of S3 Latency Flips the Ranking: Paired C2 (0 ms) vs. C3 (25 ms)"
        sub = "Same 32M × 100 commits lomax_recency (n=1, PG netem=off) · zero unexpected HTTP errors in published windows"
        aria = "Paired comparison of 0 ms vs 25 ms S3 latency across 7 targets, scale progression, and DuckDB Q3 vs Q1/Q2 I/O"
        pa_t = "A. 100-Commit DML (+ VACUUM) Wall Time — C2 (0 ms) vs. C3 (25 ms) (log scale)"
        leg_c2 = "C2 (0 ms S3 RTT)"
        leg_c3 = "C3 (25 ms S3 RTT)"
        pb_t = "B. Why Short Runs Mislead (25 ms: Delta CoW vs DV)"
        pb_sub = "CoW split: pure DML + VACUUM · 2M vs 32M also changes layout & batch size"
        pc_t = "C. Delta DV cp=100 (25 ms): Why Pinned Q3 Escapes ~90 s"
        pc_sub = "Cold vs. warm ATTACH PIN_SNAPSHOT (0 GETs .bin on Q3 vs 703/700 on Q1/Q2)"
        note_s3a = f"S3FileIO → S3A within Iceberg v3: +{fmt_num(s3a_pct, 2, lang)}% time (+39.0% reqs) · v3 uses {fmt_num(v3_save, 1, lang)}% less time than v2"
        inl_cdc_d = m3["ducklake_inline"]["cdc_load_s"] - m2["ducklake_inline"]["cdc_load_s"]
        inl_tx_d = m3["ducklake_inline"]["dml_tx_s"] - m2["ducklake_inline"]["dml_tx_s"]
        note_inl = (
            f"DuckLake Inline (+0.79% net, PG netem=off): +{fmt_num(inl_cdc_d, 1, lang)} s S3 CDC load offset by "
            f"{fmt_num(inl_tx_d, 1, lang)} s PG tx variance (6.14 GB DML WAL + 1.67 GB flush WAL)."
        )
        leg_dml = "CoW DML"
        leg_vac = "+VACUUM"
        leg_dv = "Delta DV"
        r_cold = "Cold (fresh proc)"
        r_wn = "Warm pin (nocache)"
        r_wc = "Warm pin (cached)"
        q3_callout = "Q3 warm pin: 0 GETs .bin → 2.55 s (nocache) / 0.72 s (cached)"
        q12_callout = "Q1/Q2 repeat 703 & 700 GETs .bin (~1.38 GB/rep; 4,353 reqs on Q2)"
    else:
        title = "25 ms de Atraso no S3 Invertem o Ranking: C2 (0 ms) vs. C3 (25 ms)"
        sub = "Mesma base e lotes 32M × 100 lomax_recency (n=1, PG netem=off) · zero erros HTTP inesperados nas janelas publicadas"
        aria = "Comparação pareada de 0 ms vs 25 ms de atraso S3 nos 7 alvos, progressão de escala e assimetria Q3 vs Q1/Q2"
        pa_t = "A. Tempo de DML (+ VACUUM) em 100 Commits — C2 (0 ms) vs. C3 (25 ms) (escala log)"
        leg_c2 = "C2 (0 ms S3 RTT)"
        leg_c3 = "C3 (25 ms S3 RTT)"
        pb_t = "B. Por Que Microbenchmarks Enganam (25 ms: CoW vs DV)"
        pb_sub = "CoW dividido: DML puro + VACUUM · 2M vs 32M também muda layout e lote"
        pc_t = "C. Delta DV cp=100 (25 ms): Por Que Q3 Pinada Escapa de ~90 s"
        pc_sub = "Fria vs. quente ATTACH PIN_SNAPSHOT (0 GETs .bin na Q3 vs 703/700 em Q1/Q2)"
        note_s3a = f"S3FileIO → S3A no Iceberg v3: +{fmt_num(s3a_pct, 2, lang)}% tempo (+39,0% reqs) · v3 usa {fmt_num(v3_save, 1, lang)}% menos tempo que v2"
        inl_cdc_d = m3["ducklake_inline"]["cdc_load_s"] - m2["ducklake_inline"]["cdc_load_s"]
        inl_tx_d = m3["ducklake_inline"]["dml_tx_s"] - m2["ducklake_inline"]["dml_tx_s"]
        note_inl = (
            f"DuckLake Inline (+0,79% líquido, PG netem=off): +{fmt_num(inl_cdc_d, 1, lang)} s leitura CDC S3 compensados por "
            f"{fmt_num(inl_tx_d, 1, lang)} s variância PG (6,14 GB WAL DML + 1,67 GB flush)."
        )
        leg_dml = "CoW DML"
        leg_vac = "+VACUUM"
        leg_dv = "Delta DV"
        r_cold = "Fria (proc. novo)"
        r_wn = "Quente pin (nocache)"
        r_wc = "Quente pin (cached)"
        q3_callout = "Q3 quente pin: 0 GETs .bin → 2,55 s (nocache) / 0,72 s (cached)"
        q12_callout = "Q1/Q2 repetem 703 e 700 GETs .bin (~1,38 GB/rep; 4.353 reqs na Q2)"

    w, h = 920, 594
    out = [svg_header(w, h, aria, title, sub)]

    # Top Card A
    out.append(f'  <rect x="24" y="70" width="872" height="270" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="93" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.8" font-weight="700">{esc(pa_t)}</text>')
    out.append(f'  <rect x="646" y="83" width="10" height="10" rx="2.5" fill="{SLATE}"/>')
    out.append(f'  <text x="661" y="92" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.6">{esc(leg_c2)}</text>')
    out.append(f'  <rect x="768" y="83" width="10" height="10" rx="2.5" fill="{CYAN}"/>')
    out.append(f'  <text x="783" y="92" fill="{CYAN}" font-family="{FONT_MONO}" font-size="9.6">{esc(leg_c3)}</text>')

    bx = 166
    bmax = 460.0
    min_l, max_l = math.log10(200.0), math.log10(13_000.0)

    def sw_t(sec: float) -> float:
        return max(8.0, (math.log10(max(200.0, sec)) - min_l) / (max_l - min_l) * bmax)

    # Grid ticks
    for sv, slbl in [(300, "300s"), (600, "600s"), (1000, "1,000s"), (2000, "2,000s"), (5000, "5,000s"), (10000, "10,000s")]:
        gx = bx + sw_t(sv)
        if lang == "pt":
            slbl = slbl.replace(",", ".")
        out.append(f'  <line x1="{gx:.1f}" y1="104" x2="{gx:.1f}" y2="294" stroke="{GRID}" stroke-width="1"/>')
        out.append(f'  <text x="{gx:.1f}" y="306" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.8">{slbl}</text>')

    for i, (tkey, tlbl) in enumerate(targets):
        ry = 108 + i * 26
        t2, t3 = m2[tkey]["total_s"], m3[tkey]["total_s"]
        fac = t3 / t2
        w2, w3 = sw_t(t2), sw_t(t3)
        c3_col = ROSE if tkey == "delta_dv" else (GREEN if tkey == "ducklake_inline" else (AMBER if tkey == "iceberg_v3_s3a" else CYAN))
        out.append(f'  <text x="{bx - 10}" y="{ry + 14}" text-anchor="end" fill="{TXT if tkey == "delta_dv" else TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.8" font-weight="{"700" if tkey == "delta_dv" else "600"}">{esc(tlbl)}</text>')
        out.append(f'  <rect x="{bx}" y="{ry + 2}" width="{w2:.1f}" height="8" rx="2" fill="{SLATE}"/>')
        out.append(f'  <rect x="{bx}" y="{ry + 11.5}" width="{w3:.1f}" height="8.5" rx="2" fill="{c3_col}"/>')
        pair_txt = f"{fmt_num(t2, 0, lang)} → {fmt_num(t3, 0, lang)} s"
        out.append(f'  <text x="{bx + max(w2, w3) + 8:.1f}" y="{ry + 15}" fill="{TXT}" font-family="{FONT_MONO}" font-size="9.8" font-weight="600">{esc(pair_txt)}</text>')
        # Right badge
        badge_bg = "rgba(248,113,113,0.18)" if tkey == "delta_dv" else ("rgba(52,211,153,0.16)" if tkey == "ducklake_inline" else "rgba(56,189,248,0.12)")
        badge_fg = ROSE if tkey == "delta_dv" else (GREEN if tkey == "ducklake_inline" else (AMBER if tkey == "iceberg_v3_s3a" else CYAN))
        out.append(f'  <rect x="812" y="{ry + 3}" width="68" height="18" rx="5" fill="{badge_bg}" stroke="{badge_fg}" stroke-opacity="0.5" stroke-width="1"/>')
        out.append(f'  <text x="846" y="{ry + 15.5}" text-anchor="middle" fill="{badge_fg}" font-family="{FONT_MONO}" font-size="10" font-weight="700">{fmt_x(fac, 2, lang)}</text>')

    out.append(f'  <text x="40" y="322" fill="{AMBER}" font-family="{FONT_SANS}" font-size="10" font-weight="600">{esc(note_s3a)}</text>')
    out.append(f'  <text x="40" y="334" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.6">{esc(note_inl)}</text>')

    # Bottom Left Card B: Progression 2M@10, 32M@10, 32M@100
    out.append(f'  <rect x="24" y="352" width="428" height="224" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="375" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.2" font-weight="700">{esc(pb_t)}</text>')
    out.append(f'  <text x="40" y="391" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.4">{esc(pb_sub)}</text>')

    # Legend for Card B
    out.append(f'  <rect x="40" y="401" width="9" height="9" rx="2" fill="{GREEN}"/>')
    out.append(f'  <text x="53" y="409" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="9.2">{esc(leg_dml)}</text>')
    out.append(f'  <rect x="115" y="401" width="9" height="9" rx="2" fill="{CYAN}"/>')
    out.append(f'  <text x="128" y="409" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="9.2">{esc(leg_vac)}</text>')
    out.append(f'  <rect x="190" y="401" width="9" height="9" rx="2" fill="{ROSE}"/>')
    out.append(f'  <text x="203" y="409" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="9.2">{esc(leg_dv)}</text>')

    prog = [
        ("2M @ 10", "12 DVs", dr_cow, dr_dv, "DV -12% vs +VAC" if lang == "en" else "DV -12% vs +VAC"),
        ("32M @ 10", "72 DVs", c3_10_cow, c3_10_dv, "DV 1.24× slower" if lang == "en" else "DV 1,24× pior"),
        ("32M @ 100", "703 DVs", c3_100_cow, c3_100_dv, "DV 5.83× slower" if lang == "en" else "DV 5,83× pior"),
    ]
    p_bx = 122
    p_bw = 220.0
    for idx, (plbl, dvlbl, mcow, mdv, verdict) in enumerate(prog):
        ry = 424 + idx * 48
        # Normalize each row to its own max so each checkpoint's CoW vs DV ratio is crystal-clear!
        rmax = max(mcow["total_s"], mdv["total_s"])
        wc_dml = (mcow["dml_s"] / rmax) * p_bw
        wc_vac = (mcow["vac_s"] / rmax) * p_bw
        wdv = (mdv["total_s"] / rmax) * p_bw
        out.append(f'  <text x="{p_bx - 10}" y="{ry + 11}" text-anchor="end" fill="{TXT}" font-family="{FONT_MONO}" font-size="10.2" font-weight="700">{plbl}</text>')
        out.append(f'  <text x="{p_bx - 10}" y="{ry + 24}" text-anchor="end" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.8">{dvlbl}</text>')
        # CoW stacked
        out.append(f'  <rect x="{p_bx}" y="{ry + 1}" width="{wc_dml:.1f}" height="11" rx="2" fill="{GREEN}"/>')
        out.append(f'  <rect x="{p_bx + wc_dml:.1f}" y="{ry + 1}" width="{wc_vac:.1f}" height="11" rx="2" fill="{CYAN}"/>')
        out.append(f'  <text x="{p_bx + wc_dml + wc_vac + 6:.1f}" y="{ry + 10}" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="9.2">{fmt_num(mcow["dml_s"], 0, lang)}+{fmt_num(mcow["vac_s"], 0, lang)}s</text>')
        # DV bar
        out.append(f'  <rect x="{p_bx}" y="{ry + 15}" width="{wdv:.1f}" height="11" rx="2" fill="{ROSE}"/>')
        out.append(f'  <text x="{p_bx + wdv + 6:.1f}" y="{ry + 24}" fill="{ROSE}" font-family="{FONT_MONO}" font-size="9.4" font-weight="700">{fmt_num(mdv["total_s"], 0, lang)}s</text>')
        # Verdict pill right edge
        vcol = GREEN if idx == 0 else ROSE
        out.append(f'  <text x="{p_bx}" y="{ry + 38}" fill="{vcol}" font-family="{FONT_MONO}" font-size="8.8" font-weight="700">→ {esc(verdict)}</text>')

    # Bottom Right Card C: Q3 vs Q1/Q2 pinned asymmetry
    out.append(f'  <rect x="468" y="352" width="428" height="224" rx="12" fill="{CARD}" stroke="rgba(56,189,248,0.36)" stroke-width="1.3"/>')
    out.append(f'  <text x="484" y="375" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.2" font-weight="700">{esc(pc_t)}</text>')
    out.append(f'  <text x="484" y="391" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.4">{esc(pc_sub)}</text>')

    # Compact visual matrix table inside Card C
    cols_x = [632, 720, 816]
    out.append(f'  <text x="{cols_x[0]}" y="415" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="10" font-weight="700">Q1 (point)</text>')
    out.append(f'  <text x="{cols_x[1]}" y="415" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="10" font-weight="700">Q2 (range)</text>')
    out.append(f'  <text x="{cols_x[2]}" y="415" text-anchor="middle" fill="{GREEN}" font-family="{FONT_MONO}" font-size="10" font-weight="700">Q3 (scan)</text>')
    out.append(f'  <line x1="484" y1="422" x2="880" y2="422" stroke="{BORDER}"/>')

    rows_c = [
        (r_cold, q_cold, [ROSE, ROSE, ROSE]),
        (r_wn, q_wn, [ROSE, ROSE, GREEN]),
        (r_wc, q_wc, [ROSE, ROSE, CYAN]),
    ]
    for r_i, (rlbl, vals, cols) in enumerate(rows_c):
        ry = 444 + r_i * 28
        out.append(f'  <text x="484" y="{ry}" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.4" font-weight="600">{esc(rlbl)}</text>')
        for c_i, (v_ms, col) in enumerate(zip(vals, cols)):
            v_str = f"{fmt_num(v_ms / 1000.0, 2, lang)} s" if v_ms >= 1000.0 else f"{fmt_num(v_ms, 0, lang)} ms"
            bg_c = "rgba(52,211,153,0.16)" if col in (GREEN, CYAN) else "rgba(248,113,113,0.14)"
            out.append(f'  <rect x="{cols_x[c_i] - 38}" y="{ry - 14}" width="76" height="20" rx="5" fill="{bg_c}" stroke="{col}" stroke-opacity="0.45" stroke-width="1"/>')
            out.append(f'  <text x="{cols_x[c_i]}" y="{ry}" text-anchor="middle" fill="{col}" font-family="{FONT_MONO}" font-size="10" font-weight="700">{esc(v_str)}</text>')

    # Callout footer inside Card C
    out.append(f'  <rect x="484" y="514" width="396" height="50" rx="8" fill="{CARD_DARK}" stroke="{BORDER}" stroke-width="1"/>')
    out.append(f'  <text x="496" y="534" fill="{GREEN}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700">• {esc(q3_callout)}</text>')
    out.append(f'  <text x="496" y="552" fill="{ROSE}" font-family="{FONT_MONO}" font-size="9.5">• {esc(q12_callout)}</text>')

    out.append("</svg>\n")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# SVG 5 — Matriz Qualitativa de Decisão Arquitetural (Ancorada nos Regimes C0–C3)
# ---------------------------------------------------------------------------
def build_svg5(data: dict[str, Any], lang: str) -> str:
    # Pull observed anchors directly from JSON so zero numbers drift
    c1_cow = target_dml_metrics(data["c1"], "delta_cow")
    c2_cow = target_dml_metrics(data["c2"], "delta_cow")
    c3_v3 = target_dml_metrics(data["c3"], "iceberg_v3_dv")
    c3_v2 = target_dml_metrics(data["c3"], "iceberg_v2_mor")
    c3_s3a = target_dml_metrics(data["c3"], "iceberg_v3_s3a")
    c3_dv = target_dml_metrics(data["c3"], "delta_dv")
    c3_cow = target_dml_metrics(data["c3"], "delta_cow")
    c3_inl = target_dml_metrics(data["c3"], "ducklake_inline")
    c1_puf = target_dml_metrics(data["c1"], "ducklake_puffin")
    ddv_comp = data["c3"]["targets"]["delta_dv"]["compaction"]
    ddv_bin = ddv_comp["after_s3"]["by_ext"][".bin"]
    ddv_pq = ddv_comp["after_s3"]["by_ext"][".parquet"]
    ddv_act = ddv_comp["active_snapshot_after"]
    obs_pq_cnt = int(ddv_pq["count"]) - int(ddv_act["active_data_files"])
    obs_pq_mb = (int(ddv_pq["bytes"]) - int(ddv_act["active_live_data_bytes"])) / 1e6

    s3a_pct = (c3_s3a["total_s"] / c3_v3["total_s"] - 1.0) * 100.0
    v3_save = (1.0 - c3_v3["total_s"] / c3_v2["total_s"]) * 100.0
    dv_vs_cow = c3_dv["total_s"] / c3_cow["total_s"]

    if lang == "en":
        title = "Qualitative Architecture Decision Matrix (Anchored in Observed Regimes)"
        sub = "Choosing CoW, Iceberg v3 DVs, Delta DVs, or DuckLake Inline — distinguishing direct cells from C1+C3 inference"
        aria = "Qualitative architectural decision matrix across mutation locality and cloud latency/commit frequency"
        y_top = "CLOUD RTT / HIGH COMMITS"
        y_bot = "LOW RTT / BATCH"
        x_left = "Scattered / Uniform Mutations"
        x_right = "Recency-Localized Mutations (Lomax)"

        q1_tag = "SCATTERED + CLOUD RTT"
        q1_prov = "INFERRED: C1+C3 (C4 PART 2)"
        q1_title = "Apache Iceberg v3 (Puffin DV + S3FileIO)"
        q1_l1 = f"Avoids CoW's {fmt_mb_or_gb(c1_cow['put_total'], lang)} rewrite cliff (C1)"
        q1_l2 = f"{fmt_num(v3_save, 1, lang)}% less DML time & 1.61× faster compaction vs v2 (C3)"
        q1_l3 = "1 Puffin container + parallel 206 Range GETs"

        q2_tag = "LOCALIZED + CLOUD RTT"
        q2_prov = "MEASURED: C2 + C3"
        q2_title = "Delta CoW (+VACUUM) or Iceberg v3 DV"
        q2_l1 = f"Locality slashes CoW {fmt_x(c1_cow['put_total']/c2_cow['put_total'], 2, lang)}; beats uncompacted"
        q2_l2 = f"Delta DV by {fmt_x(dv_vs_cow, 2, lang)} at 25 ms with flat 861 ms Q2"
        q2_l3 = f"Or DuckLake Inline if PG WAL ({fmt_mb_or_gb(c3_inl['pg_wal'], lang)}) & flush fit"

        q3_tag = "SCATTERED + LOW RTT / BATCH"
        q3_prov = "MEASURED: C1"
        q3_title = "Iceberg v3 DV or Delta DV (w/ tight REORG)"
        q3_l1 = "Both cut S3 PUTs >200× vs CoW at 0 ms (681–741 MB)"
        q3_l2 = "Schedule frequent REORG/rewrite before reads degrade"
        q3_l3 = f"Avoid exp. DL Puffin w/o inlining ({fmt_mb_or_gb(c1_puf['put_dv'], lang)} PUT)"

        q4_tag = "LOCALIZED + READ-HEAVY"
        q4_prov = "MEASURED: C0 + C2"
        q4_title = "Copy-on-Write (Delta CoW + VACUUM)"
        q4_l1 = "Zero delete sidecars; cleanest cold Q2 (287 ms @0ms)"
        q4_l2 = "Near-instant compaction (~1 s) & predictable latency"
        q4_l3 = "VACUUM drops obsolete files (trades short time travel)"

        r1_t = "1. SEPARATE READ RECOVERY FROM LGPD DELETION"
        r1_b = f"REORG fixes Q2 (89.7→1.0s); {obs_pq_cnt} Parquets ({fmt_num(obs_pq_mb, 0, lang)} MB) + {ddv_bin['count']} .bin stay until VACUUM."
        r2_t = "2. AUDIT THE S3 CLIENT, NOT ONLY THE FORMAT"
        r2_b = f"S3FileIO → S3A alone added +{fmt_num(s3a_pct, 2, lang)}% time, +39.0% reqs & 49.7× DV read bytes."
        r3_t = "3. NEVER TRUST '0 S3 PUT' WITHOUT DB METRICS"
        r3_b = f"Track PG WAL ({fmt_mb_or_gb(c3_inl['pg_wal'], lang)}), post-flush 1.26 GB table & {fmt_num(c3_inl['compact_s'], 1, lang)} s pause."
    else:
        title = "Matriz Qualitativa de Decisão Arquitetural (Ancorada nos Regimes Observados)"
        sub = "Quando escolher CoW, Iceberg v3 DV, Delta DV ou DuckLake Inline — separando células medidas de inferência C1+C3"
        aria = "Matriz qualitativa de decisão arquitetural cruzando localidade de mutações e frequência/latência de S3"
        y_top = "RTT NUVEM / ALTO COMMIT"
        y_bot = "RTT BAIXO / BATCH"
        x_left = "Mutações Dispersas / Uniformes"
        x_right = "Mutações Concentradas em Recência (Lomax)"

        q1_tag = "DISPERSA + RTT NUVEM"
        q1_prov = "INFERÊNCIA: C1+C3 (C4 PARTE 2)"
        q1_title = "Apache Iceberg v3 (Puffin DV + S3FileIO)"
        q1_l1 = f"Evita o penhasco de {fmt_mb_or_gb(c1_cow['put_total'], lang)} do CoW (C1)"
        q1_l2 = f"{fmt_num(v3_save, 1, lang)}% menos tempo DML e 1,61× compactação vs v2 (C3)"
        q1_l3 = "1 Puffin + GETs 206 curtos em paralelo"

        q2_tag = "LOCALIZADA + RTT NUVEM"
        q2_prov = "MEDIDO: C2 + C3"
        q2_title = "Delta CoW (+VACUUM) ou Iceberg v3 DV"
        q2_l1 = f"Localidade reduz CoW em {fmt_x(c1_cow['put_total']/c2_cow['put_total'], 2, lang)}; vence Delta DV"
        q2_l2 = f"sem compactação por {fmt_x(dv_vs_cow, 2, lang)} a 25 ms (Q2 em 861 ms)"
        q2_l3 = f"Ou DuckLake Inline se WAL PG ({fmt_mb_or_gb(c3_inl['pg_wal'], lang)}) e flush couberem"

        q3_tag = "DISPERSA + RTT BAIXO / BATCH"
        q3_prov = "MEDIDO: C1"
        q3_title = "Iceberg v3 DV ou Delta DV (REORG frequente)"
        q3_l1 = "Ambos cortam PUT >200× vs CoW a 0 ms (681–741 MB)"
        q3_l2 = "Agendar REORG/rewrite antes de degradar leitura"
        q3_l3 = f"Evitar DL Puffin exp. s/ inlining ({fmt_mb_or_gb(c1_puf['put_dv'], lang)} PUT)"

        q4_tag = "LOCALIZADA + FOCO LEITURA"
        q4_prov = "MEDIDO: C0 + C2"
        q4_title = "Copy-on-Write (Delta CoW + VACUUM)"
        q4_l1 = "Zero sidecars de delete; Q2 fria limpa (287 ms @0ms)"
        q4_l2 = "Compactação quase nula (~1 s) e latência previsível"
        q4_l3 = "VACUUM remove obsoletos (troca janela de time travel)"

        r1_t = "1. RECUPERAÇÃO DE LEITURA ≠ EXCLUSÃO FÍSICA (LGPD)"
        r1_b = f"REORG corrige Q2 (89,7→1,0s); {obs_pq_cnt} Parquets ({fmt_num(obs_pq_mb, 0, lang)} MB) + {ddv_bin['count']} .bin ficam até VACUUM."
        r2_t = "2. AUDITE O CLIENTE S3, NÃO SÓ O FORMATO"
        r2_b = f"Trocar S3FileIO → S3A somou +{fmt_num(s3a_pct, 2, lang)}% tempo, +39,0% reqs e 49,7× bytes DV lidos."
        r3_t = "3. NÃO CONFIE EM '0 PUT S3' SEM MEDIR O BANCO"
        r3_b = f"Meça WAL PG ({fmt_mb_or_gb(c3_inl['pg_wal'], lang)}), 1,26 GB retidos pós-flush e pausa ({fmt_num(c3_inl['compact_s'], 1, lang)} s)."

    w, h = 920, 526
    out = [svg_header(w, h, aria, title, sub)]

    # Axis labels
    out.append(f'  <text x="278" y="84" text-anchor="middle" fill="{ROSE}" font-family="{FONT_MONO}" font-size="10.2" font-weight="700">← {esc(x_left)}</text>')
    out.append(f'  <text x="688" y="84" text-anchor="middle" fill="{GREEN}" font-family="{FONT_MONO}" font-size="10.2" font-weight="700">{esc(x_right)} →</text>')
    out.append(f'  <text x="38" y="168" text-anchor="middle" fill="{AMBER}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700" transform="rotate(-90 38 168)">{esc(y_top)} ↑</text>')
    out.append(f'  <text x="38" y="326" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="9.5" font-weight="700" transform="rotate(-90 38 326)">↓ {esc(y_bot)}</text>')

    # 2x2 Quadrant cards with provenance badges
    quads = [
        (60, 96, CYAN, "rgba(56,189,248,0.08)", q1_tag, q1_prov, True, q1_title, [q1_l1, q1_l2, q1_l3]),
        (486, 96, GREEN, "rgba(52,211,153,0.08)", q2_tag, q2_prov, False, q2_title, [q2_l1, q2_l2, q2_l3]),
        (60, 250, AMBER, "rgba(251,191,36,0.07)", q3_tag, q3_prov, False, q3_title, [q3_l1, q3_l2, q3_l3]),
        (486, 250, VIOLET, "rgba(167,139,250,0.08)", q4_tag, q4_prov, False, q4_title, [q4_l1, q4_l2, q4_l3]),
    ]
    for qx, qy, qcol, qfill, qtag, qprov, is_inferred, qtitle, bullets in quads:
        out.append(f'  <rect x="{qx}" y="{qy}" width="410" height="142" rx="12" fill="{CARD}" stroke="{qcol}" stroke-opacity="0.45" stroke-width="1.4"/>')
        out.append(f'  <rect x="{qx}" y="{qy}" width="410" height="142" rx="12" fill="{qfill}"/>')
        out.append(f'  <text x="{qx + 16}" y="{qy + 22}" fill="{qcol}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">{esc(qtag)}</text>')
        p_col = AMBER if is_inferred else GREEN
        p_bg = "rgba(251,191,36,0.14)" if is_inferred else "rgba(52,211,153,0.12)"
        pw = max(96, int(len(qprov) * 5.25 + 14))
        px = qx + 396 - pw
        out.append(f'  <rect x="{px}" y="{qy + 9}" width="{pw}" height="17" rx="4" fill="{p_bg}" stroke="{p_col}" stroke-opacity="0.55" stroke-width="0.9"/>')
        out.append(f'  <text x="{px + pw / 2.0:.1f}" y="{qy + 20.5}" text-anchor="middle" fill="{p_col}" font-family="{FONT_MONO}" font-size="8.0" font-weight="700">{esc(qprov)}</text>')
        out.append(f'  <text x="{qx + 16}" y="{qy + 44}" fill="{TXT}" font-family="{FONT_SANS}" font-size="13.5" font-weight="700">{esc(qtitle)}</text>')
        out.append(f'  <line x1="{qx + 16}" y1="{qy + 54}" x2="{qx + 394}" y2="{qy + 54}" stroke="{BORDER}"/>')
        for b_i, bt in enumerate(bullets):
            out.append(f'  <text x="{qx + 16}" y="{qy + 76 + b_i * 22}" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="11.0">• {esc(bt)}</text>')

    # Bottom 3 operational rules strip
    rules = [
        (24, ROSE, r1_t, r1_b),
        (319, AMBER, r2_t, r2_b),
        (614, VIOLET, r3_t, r3_b),
    ]
    for rx, rcol, rt, rb in rules:
        out.append(f'  <rect x="{rx}" y="410" width="282" height="98" rx="10" fill="{CARD}" stroke="{rcol}" stroke-opacity="0.42" stroke-width="1.2"/>')
        out.append(f'  <text x="{rx + 12}" y="432" fill="{rcol}" font-family="{FONT_MONO}" font-size="8.5" font-weight="700">{esc(rt)}</text>')
        words = rb.split()
        l1, l2 = [], []
        for wd in words:
            if len(" ".join(l1 + [wd])) <= 45 and not l2:
                l1.append(wd)
            else:
                l2.append(wd)
        out.append(f'  <text x="{rx + 12}" y="458" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.2">{esc(" ".join(l1))}</text>')
        out.append(f'  <text x="{rx + 12}" y="478" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.2">{esc(" ".join(l2))}</text>')

    out.append("</svg>\n")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# SVG 6 — Anatomia Forense de DV Read Amplification e Linha do Tempo de 90 s (C3 cp=100)
# ---------------------------------------------------------------------------
def build_svg6(data: dict[str, Any], lang: str) -> str:
    forensics = data["c3_forensics"]
    st = forensics["stacks"]
    tl = forensics["q2_timeline"]
    spark_cow_s = forensics["spark_cow_q2_ms"] / 1000.0
    spark_ddv_s = st["spark_delta_s3a"]["q2_ms"] / 1000.0
    spark_ratio = spark_ddv_s / spark_cow_s
    s3a_byte_ratio = st["spark_iceberg_s3a"]["dv_bytes"] / max(1, st["spark_iceberg_s3fileio"]["dv_bytes"])

    def wrap_lines(text: str, max_chars: int = 56) -> list[str]:
        words = text.split()
        lines: list[str] = []
        cur: list[str] = []
        for wd in words:
            if len(" ".join(cur + [wd])) <= max_chars:
                cur.append(wd)
            else:
                lines.append(" ".join(cur))
                cur = [wd]
        if cur:
            lines.append(" ".join(cur))
        return lines

    if lang == "en":
        title = "Forensic Anatomy of DV Read Amplification & the 90-Second Wire Timeline"
        sub = "Decompressed C3 HTTP proxy log (cp=100, 25 ms S3 RTT) · Cold Q2 across writer × connector × reader stacks"
        aria = "Forensic breakdown of Deletion Vector read payload amplification across 6 stacks and 10-second wire timeline of DuckDB Delta DV cold Q2"
        pa_t = "A. DV Payload Amplification on Cold Q2 (wire DV bytes / active physical DV container bytes, log scale)"
        rows_spec = [
            ("spark_iceberg_s3fileio", "Spark + S3FileIO · Iceberg v3", GREEN, "GET 206 bounded"),
            ("duckdb_iceberg_httpfs", "DuckDB + httpfs · Iceberg v3", CYAN, "GET 206 parallel"),
            ("duckdb_ducklake_puffin", "DuckDB + httpfs · DuckLake Puffin", SLATE, "GET 206 (1/file)"),
            ("spark_iceberg_s3a", "Spark + Hadoop S3A · Iceberg v3", AMBER, "GET 206 offset→EOF"),
            ("spark_delta_s3a", "Spark + Hadoop S3A · Delta DV", AMBER, "GET 206 +700 HEAD"),
            ("duckdb_delta_kernel", "DuckDB + delta-kernel · Delta DV", ROSE, "GET 200 full serial!"),
        ]
        pb_t = f"B. DuckDB Delta DV Cold Q2 Wire Timeline (89.71 s · max_zero_gap = {tl['max_zero_gap_s']} s)"
        pb_sub = "Completed HTTP requests per 10 s bucket (log scale) — continuous work, zero 85 s idle stall"
        leg_bin = "0–85s: 700 serial GET 200 on 4 .bin containers (1.37 GB transferred)"
        leg_pq = "85–90s: 3,651 parallel .parquet requests (2,944 GET 206 + 707 HEAD)"
        resume_note = f"@{tl['resume_206_sec']}s: 0101.json GET 206 = {fmt_num(tl['resume_206_ms'], 0, lang)} ms (0.03%)"
        pc_t = "C. Three Causal Layers Cleanly Separated"
        s3fio_amp = fmt_x(st["spark_iceberg_s3fileio"]["payload_amp"], 2, lang)
        s3a_amp = fmt_x(st["spark_iceberg_s3a"]["payload_amp"], 1, lang)
        boxes = [
            (
                AMBER,
                "1. CONNECTOR (S3FileIO vs Hadoop S3A)",
                f"Same 1.23 MB Iceberg v3 Puffin: S3FileIO reads 1.58 MB ({s3fio_amp}) vs S3A 78.6 MB ({s3a_amp}, offset→EOF) — {fmt_x(s3a_byte_ratio, 1, lang)} more DV bytes.",
            ),
            (
                ROSE,
                "2. CROSS-ENGINE DELTA DV (SPARK vs DUCKDB)",
                f"Spark native Q2 also degrades {fmt_x(spark_ratio, 1, lang)} vs CoW ({fmt_num(spark_ddv_s, 2, lang)}s vs {fmt_num(spark_cow_s, 2, lang)}s, 567 MB .bin); DuckDB hits 89.71s via 700 serial GET 200s.",
            ),
            (
                CYAN,
                "3. 85 s STREAM RESUME (EFFECT, NOT CAUSE)",
                "700 serial .bin GETs take ~85s → 101.json resumes in 26 ms (206); at exact EOF, bytes=N-(N-1) violates RFC 9110 §14.1.2 (HTTP 400).",
            ),
        ]
    else:
        title = "Anatomia Forense da Amplificação de Leitura de DVs e Linha do Tempo de 90 s"
        sub = "Log HTTP bruto da C3 (cp=100, 25 ms S3 RTT) · Q2 fria cruzando escritor × conector × leitor"
        aria = "Decomposição forense da amplificação de payload de Deletion Vectors em 6 pilhas e linha do tempo por janelas de 10 s da Q2 fria"
        pa_t = "A. Amplificação de Payload de DVs na Q2 Fria (bytes DV transferidos / bytes físicos ativos, escala log)"
        rows_spec = [
            ("spark_iceberg_s3fileio", "Spark + S3FileIO · Iceberg v3", GREEN, "GET 206 delimitado"),
            ("duckdb_iceberg_httpfs", "DuckDB + httpfs · Iceberg v3", CYAN, "GET 206 paralelo"),
            ("duckdb_ducklake_puffin", "DuckDB + httpfs · DuckLake Puffin", SLATE, "GET 206 (1/arquivo)"),
            ("spark_iceberg_s3a", "Spark + Hadoop S3A · Iceberg v3", AMBER, "GET 206 offset→EOF"),
            ("spark_delta_s3a", "Spark + Hadoop S3A · Delta DV", AMBER, "GET 206 +700 HEAD"),
            ("duckdb_delta_kernel", "DuckDB + delta-kernel · Delta DV", ROSE, "GET 200 integral serial!"),
        ]
        pb_t = f"B. Linha do Tempo HTTP da Q2 Fria Delta DV (89,71 s · max_zero_gap = {tl['max_zero_gap_s']} s)"
        pb_sub = "Requisições HTTP concluídas por janela de 10 s (escala log) — tráfego contínuo, zero pausa ociosa"
        leg_bin = "0–85s: 700 GET 200 seriais nos 4 contêineres .bin (1,37 GB transferidos)"
        leg_pq = "85–90s: 3.651 requisições .parquet em paralelo (2.944 GET 206 + 707 HEAD)"
        resume_note = f"@{tl['resume_206_sec']}s: 0101.json GET 206 = {fmt_num(tl['resume_206_ms'], 0, lang)} ms (0,03%)"
        pc_t = "C. Três Camadas Causais Separadas"
        s3fio_amp = fmt_x(st["spark_iceberg_s3fileio"]["payload_amp"], 2, lang)
        s3a_amp = fmt_x(st["spark_iceberg_s3a"]["payload_amp"], 1, lang)
        boxes = [
            (
                AMBER,
                "1. CONECTOR S3 (S3FileIO vs Hadoop S3A)",
                f"Mesmo Puffin 1,23 MB do Iceberg v3: S3FileIO lê 1,58 MB ({s3fio_amp}) vs S3A 78,6 MB ({s3a_amp}, offset→EOF) — {fmt_x(s3a_byte_ratio, 1, lang)} mais bytes.",
            ),
            (
                ROSE,
                "2. DELTA DV ENTRE MOTORES (SPARK vs DUCKDB)",
                f"No próprio Spark a Q2 degrada {fmt_x(spark_ratio, 1, lang)} vs CoW ({fmt_num(spark_ddv_s, 2, lang)}s vs {fmt_num(spark_cow_s, 2, lang)}s, 567 MB .bin); DuckDB chega a 89,71s c/ 700 GET 200 seriais.",
            ),
            (
                CYAN,
                "3. RETOMADA AOS 85 s (CONSEQUÊNCIA, NÃO CAUSA)",
                "700 .bin seriais levam ~85s → 101.json retoma em 26 ms (206); no EOF exato, bytes=N-(N-1) viola a RFC 9110 §14.1.2 (HTTP 400).",
            ),
        ]

    w, h = 920, 586
    out = [svg_header(w, h, aria, title, sub)]

    # Panel A: 6-stack DV Payload Amplification
    out.append(f'  <rect x="24" y="68" width="872" height="242" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="90" fill="{TXT}" font-family="{FONT_SANS}" font-size="12.2" font-weight="700">{esc(pa_t)}</text>')

    bx = 248.0
    bmax = 242.0
    lmin, lmax = math.log10(0.75), math.log10(240.0)

    def sw_amp(amp: float) -> float:
        return max(6.0, (math.log10(max(0.75, amp)) - lmin) / (lmax - lmin) * bmax)

    for tv, tlbl in [(1.0, "1×"), (3.0, "3×"), (10.0, "10×"), (30.0, "30×"), (100.0, "100×"), (200.0, "200×")]:
        gx = bx + sw_amp(tv)
        stroke_d = ' stroke-dasharray="3 3"' if tv == 1.0 else ""
        gcol = SLATE if tv == 1.0 else GRID
        out.append(f'  <line x1="{gx:.1f}" y1="100" x2="{gx:.1f}" y2="282" stroke="{gcol}" stroke-width="1"{stroke_d}/>')
        out.append(f'  <text x="{gx:.1f}" y="295" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.8">{tlbl}</text>')

    for idx, (skey, slbl, col, mode_note) in enumerate(rows_spec):
        sd = st[skey]
        ry = 104 + idx * 30
        amp = float(sd["payload_amp"])
        bw = sw_amp(amp)
        cont_noun = "Puffin" if "iceberg" in skey or "ducklake" in skey else ".bin"
        if sd["active_phys_files"] > 1 and cont_noun == "Puffin":
            cont_noun = "Puffins"
        sub_state = f"{sd['active_dvs']} DVs / {sd['active_phys_files']} {cont_noun} ({fmt_mb_or_gb(sd['active_phys_bytes'], lang)})"
        out.append(f'  <text x="{bx - 10:.1f}" y="{ry + 11}" text-anchor="end" fill="{TXT if skey == "duckdb_delta_kernel" else TXT_SOFT}" font-family="{FONT_SANS}" font-size="10.2" font-weight="{"700" if skey == "duckdb_delta_kernel" else "600"}">{esc(slbl)}</text>')
        out.append(f'  <text x="{bx - 10:.1f}" y="{ry + 22}" text-anchor="end" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.3">{esc(sub_state)}</text>')
        out.append(f'  <rect x="{bx:.1f}" y="{ry + 4}" width="{bw:.1f}" height="15" rx="3.5" fill="{col}" fill-opacity="0.88"/>')
        amp_decimals = 1 if amp >= 10.0 else 2
        wire_txt = f"{fmt_x(amp, amp_decimals, lang)} · {fmt_mb_or_gb(sd['dv_bytes'], lang)} ({sd['dv_gets']}× {mode_note})"
        out.append(f'  <text x="{bx + bw + 7:.1f}" y="{ry + 15.5}" fill="{col if skey == "duckdb_delta_kernel" else TXT}" font-family="{FONT_MONO}" font-size="9.0" font-weight="{"700" if amp >= 50 else "600"}">{esc(wire_txt)}</text>')
        # Q2 latency pill on right
        q2_s = sd["q2_ms"] / 1000.0
        q2_lbl = f"Q2 {fmt_num(q2_s, 2, lang)}s"
        p_bg = "rgba(248,113,113,0.16)" if q2_s >= 20 else ("rgba(52,211,153,0.14)" if q2_s <= 2.0 else "rgba(56,189,248,0.12)")
        p_fg = ROSE if q2_s >= 20 else (GREEN if q2_s <= 2.0 else CYAN)
        out.append(f'  <rect x="802" y="{ry + 3}" width="80" height="19" rx="5" fill="{p_bg}" stroke="{p_fg}" stroke-opacity="0.5" stroke-width="1"/>')
        out.append(f'  <text x="842" y="{ry + 16}" text-anchor="middle" fill="{p_fg}" font-family="{FONT_MONO}" font-size="9.2" font-weight="700">{esc(q2_lbl)}</text>')

    # Panel B (Bottom-Left): 10s Wire Timeline of DuckDB Delta DV Cold Q2
    out.append(f'  <rect x="24" y="320" width="482" height="250" rx="12" fill="{CARD}" stroke="rgba(248,113,113,0.38)" stroke-width="1.3"/>')
    out.append(f'  <text x="40" y="342" fill="{TXT}" font-family="{FONT_SANS}" font-size="11.8" font-weight="700">{esc(pb_t)}</text>')
    out.append(f'  <text x="40" y="357" fill="{MUTED}" font-family="{FONT_SANS}" font-size="9.2">{esc(pb_sub)}</text>')

    px0, px1 = 76.0, 488.0
    py0, py1 = 386.0, 500.0
    ymax_l = math.log10(5500.0)

    def sy_tl(cnt: int) -> float:
        if cnt <= 0:
            return py1
        return py1 - (math.log10(max(1.0, float(cnt))) / ymax_l) * (py1 - py0)

    for yv, ylbl in [(10, "10"), (100, "100"), (1000, "1k"), (4000, "4k")]:
        yy = sy_tl(yv)
        out.append(f'  <line x1="{px0:.1f}" y1="{yy:.1f}" x2="{px1:.1f}" y2="{yy:.1f}" stroke="{GRID}" stroke-width="1"/>')
        out.append(f'  <text x="{px0 - 7:.1f}" y="{yy + 3.5:.1f}" text-anchor="end" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.8">{ylbl}</text>')

    b_bins = tl["bin_by_10s"]
    b_pqs = tl["pq_by_10s"]
    b_oth = tl["other_by_10s"]
    slot_w = (px1 - px0) / 9.0
    bar_w = 28.0
    for bi in range(9):
        cx = px0 + (bi + 0.5) * slot_w
        bx_i = cx - bar_w / 2.0
        tot = b_bins[bi] + b_pqs[bi] + b_oth[bi]
        y_top_b = sy_tl(tot)
        tot_h = py1 - y_top_b
        if b_pqs[bi] > 0:
            # Show .bin base + .parquet burst top proportionally in log height
            y_bin_top = sy_tl(b_bins[bi])
            h_bin = py1 - y_bin_top
            h_pq = y_bin_top - y_top_b
            out.append(f'  <rect x="{bx_i:.1f}" y="{y_top_b:.1f}" width="{bar_w:.1f}" height="{max(2.0, h_pq):.1f}" rx="3" fill="{CYAN}"/>')
            out.append(f'  <rect x="{bx_i:.1f}" y="{y_bin_top:.1f}" width="{bar_w:.1f}" height="{max(2.0, h_bin):.1f}" rx="2" fill="{ROSE}"/>')
            out.append(f'  <text x="{cx:.1f}" y="{y_top_b - 5:.1f}" text-anchor="middle" fill="{CYAN}" font-family="{FONT_MONO}" font-size="8.6" font-weight="700">{fmt_int(tot, lang)}</text>')
        else:
            out.append(f'  <rect x="{bx_i:.1f}" y="{y_top_b:.1f}" width="{bar_w:.1f}" height="{max(2.0, tot_h):.1f}" rx="3" fill="{ROSE}"/>')
            out.append(f'  <text x="{cx:.1f}" y="{y_top_b - 5:.1f}" text-anchor="middle" fill="{ROSE}" font-family="{FONT_MONO}" font-size="8.6" font-weight="700">{b_bins[bi]}</text>')
        xlbl = f"{bi*10}–{(bi+1)*10}s"
        out.append(f'  <text x="{cx:.1f}" y="{py1 + 14:.1f}" text-anchor="middle" fill="{MUTED}" font-family="{FONT_MONO}" font-size="8.2">{xlbl}</text>')

    # Callout pill for 85s 101.json 206 resume
    out.append(f'  <rect x="174" y="366" width="268" height="18" rx="4" fill="rgba(251,191,36,0.14)" stroke="{AMBER}" stroke-opacity="0.6" stroke-width="0.9"/>')
    out.append(f'  <text x="308" y="378.5" text-anchor="middle" fill="{AMBER}" font-family="{FONT_MONO}" font-size="8.4" font-weight="700">{esc(resume_note)}</text>')

    # Two-line stacked legend bottom of Panel B
    out.append(f'  <rect x="40" y="527" width="9" height="9" rx="2" fill="{ROSE}"/>')
    out.append(f'  <text x="54" y="535" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="8.6">{esc(leg_bin)}</text>')
    out.append(f'  <rect x="40" y="544" width="9" height="9" rx="2" fill="{CYAN}"/>')
    out.append(f'  <text x="54" y="552" fill="{TXT_SOFT}" font-family="{FONT_MONO}" font-size="8.6">{esc(leg_pq)}</text>')

    # Panel C (Bottom-Right): Three Layers Separated
    out.append(f'  <rect x="518" y="320" width="378" height="250" rx="12" fill="{CARD}" stroke="{BORDER}" stroke-width="1.3"/>')
    out.append(f'  <text x="534" y="342" fill="{TXT}" font-family="{FONT_SANS}" font-size="11.8" font-weight="700">{esc(pc_t)}</text>')

    for bi, (bcol, btitle, bbody) in enumerate(boxes):
        by = 353 + bi * 69
        out.append(f'  <rect x="532" y="{by}" width="350" height="63" rx="8" fill="{CARD_DARK}" stroke="{bcol}" stroke-opacity="0.48" stroke-width="1.1"/>')
        out.append(f'  <text x="543" y="{by + 15}" fill="{bcol}" font-family="{FONT_MONO}" font-size="8.5" font-weight="700">{esc(btitle)}</text>')
        wlines = wrap_lines(bbody, max_chars=57)
        for li, wl in enumerate(wlines[:3]):
            out.append(f'  <text x="543" y="{by + 29 + li * 12.5:.1f}" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="9.3">{esc(wl)}</text>')

    out.append("</svg>\n")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# Open Graph Card (1200×630) -> rendered to PNG via headless Chrome
# ---------------------------------------------------------------------------
def build_og_svg(data: dict[str, Any], lang: str) -> str:
    sw = data["sweep"]
    u_20 = [p for p in sw["points"] if p["dist"] == "uniform" and p["rows_requested"] == 64000][0]
    l_20 = [p for p in sw["points"] if p["dist"] == "lomax_recency" and p["rows_requested"] == 64000][0]
    ratio = u_20["put_payload_bytes"] / l_20["put_payload_bytes"]

    m2 = {t: target_dml_metrics(data["c2"], t) for t in ("delta_cow", "delta_dv", "iceberg_v3_dv", "ducklake_inline")}
    m3 = {t: target_dml_metrics(data["c3"], t) for t in ("delta_cow", "delta_dv", "iceberg_v3_dv", "ducklake_inline")}
    dv_jump = m3["delta_dv"]["total_s"] / m2["delta_dv"]["total_s"]

    if lang == "en":
        pill = "danielafonso.dev · Lakehouse Architecture Benchmark"
        h1 = "The cost of updates in"
        h2 = "Delta Lake, Iceberg and DuckLake"
        sub = "Spatial Locality · 25 ms S3 RTT · Delta 4.4 vs. Iceberg v3 vs. DuckLake 1.1"
        k1_v, k1_l = fmt_x(ratio, 2, lang), "less CoW at p = 0.2%"
        k2_v, k2_l = fmt_x(dv_jump, 2, lang), "Delta DV at 25 ms RTT"
        k3_v, k3_l = "0 / 0", "EXCEPT ALL · 7 targets"
        rt_h = "32M × 100 COMMITS (0 ms → 25 ms S3)"
        footer = "Daniel Taborda Afonso · Spark 4.0.5 · DuckDB 2.0.1 · PostgreSQL 17.12 · 4.07M Audited HTTP Logs"
    else:
        pill = "danielafonso.dev · Benchmark de Arquitetura Lakehouse"
        h1 = "O custo de atualizar dados em"
        h2 = "Delta Lake, Iceberg e DuckLake"
        sub = "Localidade Espacial · 25 ms S3 RTT · Delta 4.4 vs. Iceberg v3 vs. DuckLake 1.1"
        k1_v, k1_l = fmt_x(ratio, 2, lang), "menos CoW em p = 0,2%"
        k2_v, k2_l = fmt_x(dv_jump, 2, lang), "Delta DV sob 25 ms RTT"
        k3_v, k3_l = "0 / 0", "EXCEPT ALL · 7 alvos"
        rt_h = "32M × 100 COMMITS (0 ms → 25 ms S3)"
        footer = "Daniel Taborda Afonso · Spark 4.0.5 · DuckDB 2.0.1 · PostgreSQL 17.12 · 4,07M Logs HTTP Auditados"

    w, h = 1200, 630
    out = [f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}">
  <defs>
    <radialGradient id="og-c" cx="14%" cy="14%" r="55%">
      <stop offset="0%" stop-color="{CYAN}" stop-opacity="0.16"/>
      <stop offset="100%" stop-color="{CYAN}" stop-opacity="0"/>
    </radialGradient>
    <radialGradient id="og-g" cx="88%" cy="88%" r="55%">
      <stop offset="0%" stop-color="{GREEN}" stop-opacity="0.14"/>
      <stop offset="100%" stop-color="{GREEN}" stop-opacity="0"/>
    </radialGradient>
  </defs>
  <rect width="{w}" height="{h}" fill="{BG}"/>
  <rect width="{w}" height="{h}" fill="url(#og-c)"/>
  <rect width="{w}" height="{h}" fill="url(#og-g)"/>
  <rect x="26" y="26" width="{w - 52}" height="{h - 52}" rx="22" fill="none" stroke="{BORDER}" stroke-width="1.5"/>

  <rect x="64" y="66" width="528" height="36" rx="18" fill="rgba(52,211,153,0.10)" stroke="rgba(52,211,153,0.40)" stroke-width="1.2"/>
  <text x="86" y="89" fill="{GREEN}" font-family="{FONT_MONO}" font-size="13.8" font-weight="600">{esc(pill)}</text>

  <text x="64" y="176" fill="#f8fafc" font-family="{FONT_SANS}" font-size="{40 if lang == 'pt' else 48}" font-weight="800" letter-spacing="-1.2">{esc(h1)}</text>
  <text x="64" y="238" fill="{CYAN}" font-family="{FONT_SANS}" font-size="{40 if lang == 'pt' else 38}" font-weight="800" letter-spacing="-1.2">{esc(h2)}</text>
  <text x="64" y="282" fill="{TXT_SOFT}" font-family="{FONT_SANS}" font-size="16.2">{esc(sub)}</text>
"""]

    # 3 KPI cards bottom-left
    kpis = [(64, GREEN, k1_v, k1_l), (274, ROSE, k2_v, k2_l), (484, CYAN, k3_v, k3_l)]
    for kx, kcol, kv, kl in kpis:
        out.append(f'  <rect x="{kx}" y="330" width="194" height="122" rx="16" fill="{CARD}" stroke="{BORDER}" stroke-width="1.4"/>')
        out.append(f'  <text x="{kx + 20}" y="384" fill="{kcol}" font-family="{FONT_MONO}" font-size="30" font-weight="700">{esc(kv)}</text>')
        out.append(f'  <text x="{kx + 20}" y="422" fill="{MUTED}" font-family="{FONT_SANS}" font-size="13.2">{esc(kl)}</text>')

    # Right panel: paired flip card
    out.append(f'  <rect x="722" y="96" width="414" height="402" rx="18" fill="{CARD}" stroke="{BORDER}" stroke-width="1.5"/>')
    out.append(f'  <text x="752" y="136" fill="{CYAN}" font-family="{FONT_MONO}" font-size="13" font-weight="700">{esc(rt_h)}</text>')

    rows_og = [
        ("Delta DV", m2["delta_dv"]["total_s"], m3["delta_dv"]["total_s"], ROSE),
        ("Delta CoW (+VAC)", m2["delta_cow"]["total_s"], m3["delta_cow"]["total_s"], CYAN),
        ("Iceberg v3 DV", m2["iceberg_v3_dv"]["total_s"], m3["iceberg_v3_dv"]["total_s"], CYAN),
        ("DuckLake Inline", m2["ducklake_inline"]["total_s"], m3["ducklake_inline"]["total_s"], GREEN),
    ]
    max_l = math.log10(13000.0)
    min_l = math.log10(200.0)

    def bw_og(sec: float) -> float:
        return max(18.0, (math.log10(max(200.0, sec)) - min_l) / (max_l - min_l) * 235.0)

    for i, (lbl, t2, t3, col) in enumerate(rows_og):
        ry = 178 + i * 78
        fac = t3 / t2
        w2, w3 = bw_og(t2), bw_og(t3)
        out.append(f'  <text x="752" y="{ry}" fill="{TXT}" font-family="{FONT_SANS}" font-size="16" font-weight="700">{esc(lbl)}</text>')
        out.append(f'  <rect x="1032" y="{ry - 17}" width="78" height="24" rx="7" fill="rgba(56,189,248,0.12)" stroke="{col}" stroke-opacity="0.55" stroke-width="1.2"/>')
        out.append(f'  <text x="1071" y="{ry - 1}" text-anchor="middle" fill="{col}" font-family="{FONT_MONO}" font-size="12.5" font-weight="700">{fmt_x(fac, 2, lang)}</text>')
        # 0 ms bar
        out.append(f'  <rect x="752" y="{ry + 10}" width="{w2:.1f}" height="12" rx="4" fill="{SLATE}"/>')
        out.append(f'  <text x="{752 + w2 + 8:.1f}" y="{ry + 20}" fill="{MUTED}" font-family="{FONT_MONO}" font-size="11.5">{fmt_num(t2, 0, lang)} s</text>')
        # 25 ms bar
        out.append(f'  <rect x="752" y="{ry + 28}" width="{w3:.1f}" height="15" rx="4" fill="{col}"/>')
        out.append(f'  <text x="{752 + w3 + 8:.1f}" y="{ry + 40}" fill="{col}" font-family="{FONT_MONO}" font-size="12.5" font-weight="700">{fmt_num(t3, 0, lang)} s</text>')

    out.append(f'  <line x1="64" y1="534" x2="1136" y2="534" stroke="{BORDER}" stroke-width="1.2"/>')
    out.append(f'  <text x="64" y="568" fill="{MUTED}" font-family="{FONT_MONO}" font-size="14.5">{esc(footer)}</text>')
    out.append("</svg>\n")
    return "\n".join(out)


def render_svg_to_png_chrome(svg_path: Path, png_path: Path, width: int, height: int) -> None:
    chrome = shutil.which("google-chrome") or shutil.which("chromium")
    if not chrome:
        raise RuntimeError("google-chrome/chromium não encontrado para renderizar PNG")
    with tempfile.TemporaryDirectory() as td:
        html_file = Path(td) / "wrap.html"
        html_file.write_text(
            f"""<!doctype html><html><body style="margin:0;padding:0;background:{BG};overflow:hidden;">
<img src="{svg_path.resolve().as_uri()}" width="{width}" height="{height}" style="display:block;"/>
</body></html>""",
            encoding="utf-8",
        )
        cmd = [
            chrome,
            "--headless=new",
            "--disable-gpu",
            "--no-sandbox",
            "--hide-scrollbars",
            f"--window-size={width},{height}",
            f"--screenshot={png_path.resolve()}",
            html_file.resolve().as_uri(),
        ]
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0 or not png_path.exists():
            raise RuntimeError(f"Falha ao renderizar {svg_path.name} -> {png_path.name}: {res.stderr}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Gera os 5 SVGs bilíngues e imagens OG a partir dos JSONs certificados v1.3.")
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=ROOT / "editorial_assets",
    )
    parser.add_argument("--preview-dir", type=Path, default=None, help="Opcional: renderiza PNGs de inspeção visual para todos os SVGs.")
    args = parser.parse_args()

    data = load_certified_data(args.results_dir)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    if args.preview_dir:
        args.preview_dir.mkdir(parents=True, exist_ok=True)

    builders = [
        ("01-occupancy-cliff", build_svg1, 920, 504),
        ("02-where-cost-lives", build_svg2, 920, 588),
        ("03-debt-and-recovery", build_svg3, 920, 568),
        ("04-cloud-latency-inversion", build_svg4, 920, 594),
        ("05-architecture-decision-matrix", build_svg5, 920, 526),
        ("06-dv-read-amplification", build_svg6, 920, 586),
    ]

    for stem, fn, w, h in builders:
        for lang in ("en", "pt"):
            svg_text = fn(data, lang)
            out_svg = args.out_dir / f"{stem}-{lang}.svg"
            out_svg.write_text(svg_text, encoding="utf-8")
            print(f"[SVG] {out_svg} ({len(svg_text)} B)")
            if args.preview_dir:
                render_svg_to_png_chrome(out_svg, args.preview_dir / f"{stem}-{lang}.png", w, h)

    # Render OG PNGs via temporary SVG
    with tempfile.TemporaryDirectory() as td:
        for lang in ("en", "pt"):
            og_svg_path = Path(td) / f"og-{lang}.svg"
            og_svg_path.write_text(build_og_svg(data, lang), encoding="utf-8")
            og_png = args.out_dir / f"og-{lang}.png"
            render_svg_to_png_chrome(og_svg_path, og_png, 1200, 630)
            print(f"[OG]  {og_png} ({og_png.stat().st_size} B)")

    print("Gerador editorial concluído com sucesso.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
