#!/usr/bin/env python3
"""Independent artifact auditor for Contract v1.3 (outside TRACKED_GLOBS).

Preserves the frozen `code_sha256` across `bench/`, `tests/`, `docker/`, `proxy/`, `Makefile`,
and `compose.yaml`, verifying:
- Complete artifact inventory (8 JSON summaries + 4 relational oracles + 4 raw HTTP logs under `--require-article-v1-pack`).
- Strict cell identity by requested run ID (never trusting self-reported `cell` fields alone).
- Independent recomputation of `code_sha256`, `running_images_sha256`, and `run_fingerprint`.
- Contractual RTT bounds (S3 and PostgreSQL) across initial and resumed calibrations.
- Complete 7-target coverage, batches `1..K`, `delta_cow` `VACUUM` runs, Q1/Q2/Q3 queries,
  recomputed warm medians, and oracle/EXCEPT ALL equivalence across every checkpoint.
- Byte-for-byte reconciliation of `[log_start_offset, log_end_offset)` windows against
  decompressed `access.jsonl.gz` logs (line boundaries, zero window overlap, exact `put_payload_bytes`,
  chronological `HEAD 404 -> PUT 200` pre-put probe validation, and zero unexpected `4xx`/`5xx` errors).
"""

from __future__ import annotations

import argparse
import bisect
import gzip
import hashlib
import json
import math
import statistics
import sys
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bench.config import (
    CONTRACT_VERSION,
    NETEM_HEAD_BOUNDS_MS,
    PG_NETEM_BOUNDS_MS,
    SEED,
    TARGET_ROW_GROUP_BYTES,
    get_scale,
)
from bench.provenance import EXPECTED_CONTAINERS, compute_code_fingerprint, hash_running_container_images
from bench.s3_accounting import parse_s3_jsonl_text
from bench.sampling import sample_positions_without_replacement

FROZEN_CODE_SHA256 = "1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f"

LITERAL_7_TARGETS = [
    "delta_cow",
    "delta_dv",
    "iceberg_v2_mor",
    "iceberg_v3_dv",
    "iceberg_v3_s3a",
    "ducklake_puffin",
    "ducklake_inline",
]

SPARK_TARGETS = {
    "delta_cow",
    "delta_dv",
    "iceberg_v2_mor",
    "iceberg_v3_dv",
    "iceberg_v3_s3a",
}

EXPECTED_SWEEP_POINTS = [
    ("uniform", 2e-6, 64),
    ("uniform", 5e-6, 160),
    ("uniform", 1e-5, 320),
    ("uniform", 2e-5, 640),
    ("uniform", 5e-5, 1600),
    ("uniform", 2e-4, 6400),
    ("uniform", 2e-3, 64000),
    ("lomax_recency", 5e-6, 160),
    ("lomax_recency", 2e-5, 640),
    ("lomax_recency", 2e-4, 6400),
    ("lomax_recency", 2e-3, 64000),
]

EXPECTED_CELL_SPECS: dict[str, dict[str, Any]] = {
    "v13_dryrun_uniform_0ms": {
        "scale": "dryrun", "dist": "uniform", "netem": "off", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "post_compact"],
    },
    "v13_dryrun_lomax_0ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "off", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "post_compact"],
        "allow_custom_cell_none": True,
    },
    "v13_dryrun_lomax_25ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "post_compact"],
    },
    "v13_full32m_init_parity": {
        "scale": "full32m", "dist": "uniform", "netem": "off", "pg_netem": "off",
        "init_only": True, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0"],
    },
    "v13_full32m_uniform_0ms": {
        "scale": "full32m", "dist": "uniform", "netem": "off", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "25", "50", "100", "post_compact"],
    },
    "v13_full32m_lomax_0ms": {
        "scale": "full32m", "dist": "lomax_recency", "netem": "off", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "25", "50", "100", "post_compact"],
    },
    "v13_full32m_lomax_25ms": {
        "scale": "full32m", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "25", "50", "100", "post_compact"],
    },
    "v13_full32m_uniform_25ms": {
        "scale": "full32m", "dist": "uniform", "netem": "25ms", "pg_netem": "off",
        "init_only": False, "seed_offset": 0, "expected_targets": LITERAL_7_TARGETS,
        "expected_checkpoints": ["0", "1", "5", "10", "25", "50", "100", "post_compact"],
    },
}

ARTICLE_V1_CELLS = [
    "v13_dryrun_uniform_0ms",
    "v13_dryrun_lomax_0ms",
    "v13_dryrun_lomax_25ms",
    "v13_full32m_init_parity",
    "v13_full32m_uniform_0ms",
    "v13_full32m_lomax_0ms",
    "v13_full32m_lomax_25ms",
]

ARTICLE_V1_PROXY_LOG_CELLS = [
    "v13_dryrun_uniform_0ms",
    "v13_dryrun_lomax_0ms",
    "v13_dryrun_lomax_25ms",
    "v13_full32m_lomax_25ms",
]

EXPECTED_QUERIES = ("q1_point_lookup", "q2_recent_range_agg", "q3_full_scan_agg")
DATA_EXTS = (".parquet", ".bin", ".puffin")


class AuditCollector:
    def __init__(self) -> None:
        self.failures: list[str] = []
        self.warnings: list[str] = []
        self.passes: list[str] = []

    def check(self, cond: bool, msg: str) -> None:
        if not cond:
            self.failures.append(msg)

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)

    def ok(self, msg: str) -> None:
        self.passes.append(msg)


def _is_pos_finite(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val > 0.0


def _recompute_run_fingerprint(summary: dict[str, Any]) -> str:
    profile = get_scale(summary["scale"])
    payload = {
        "contract_version": summary["contract_version"],
        "code_sha256": summary["code_sha256"],
        "running_images_sha256": summary["provenance"]["running_images_sha256"],
        "cell": summary["cell"],
        "scale": summary["scale"],
        "dist": summary["dist"],
        "netem": summary["netem"],
        "pg_netem": summary["pg_netem"],
        "delta_mode": summary["delta_mode"],
        "spark_reads_all": bool(summary["spark_reads_all"]),
        "init_only": bool(summary["init_only"]),
        "expected_targets": list(summary["expected_targets"]),
        "seed": SEED,
        "seed_offset": int(summary["seed_offset"]),
        "target_row_group_bytes": TARGET_ROW_GROUP_BYTES,
        "oracle_contract_version": CONTRACT_VERSION,
        "base_manifest_sha256": summary["base_manifest_sha256"],
        "input_manifest_sha256": summary["input_manifest_sha256"],
        "num_base_files": profile.num_base_files,
        "commits": profile.commits,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _check_images_map(ac: AuditCollector, label: str, imgs: Any, expected_sha: str | None = None) -> str | None:
    if not isinstance(imgs, dict):
        ac.check(False, f"[{label}] running_container_images ausente ou inválido")
        return None
    missing = [c for c in EXPECTED_CONTAINERS if c not in imgs]
    ac.check(not missing, f"[{label}] containers ausentes em running_container_images: {missing}")
    for cname in EXPECTED_CONTAINERS:
        entry = imgs.get(cname) or {}
        ac.check(bool(entry.get("image_id")), f"[{label}] image_id vazio em {cname}")
    recomputed = hash_running_container_images(imgs)
    if expected_sha is not None:
        ac.check(
            recomputed == expected_sha,
            f"[{label}] running_images_sha256 divergente: gravado={expected_sha} recalc={recomputed}",
        )
    return recomputed


def _check_s3_window(
    ac: AuditCollector,
    label: str,
    acc: Any,
    require_nonempty: bool = False,
    require_put: bool = False,
    collector: list[tuple[str, dict[str, Any]]] | None = None,
) -> None:
    if not isinstance(acc, dict):
        ac.check(False, f"[{label}] janela S3 ausente")
        return
    ac.check(acc.get("log_missing") is False, f"[{label}] log_missing != False")
    start_off = acc.get("log_start_offset")
    end_off = acc.get("log_end_offset")
    offsets_ok = (
        isinstance(start_off, int)
        and isinstance(end_off, int)
        and not isinstance(start_off, bool)
        and not isinstance(end_off, bool)
        and 0 <= start_off <= end_off
    )
    ac.check(offsets_ok, f"[{label}] offsets inválidos: start={start_off}, end={end_off}")
    ac.check(acc.get("parse_errors", 1) == 0, f"[{label}] parse_errors={acc.get('parse_errors')}")
    ac.check(acc.get("unknown_length_puts", 1) == 0, f"[{label}] unknown_length_puts={acc.get('unknown_length_puts')}")
    ac.check(acc.get("http_errors_unexpected", 1) == 0, f"[{label}] http_errors_unexpected={acc.get('http_errors_unexpected')}")
    ac.check(acc.get("http_503_count", 1) == 0, f"[{label}] http_503_count={acc.get('http_503_count')}")
    ac.check(acc.get("head_404_data_files", 1) == 0, f"[{label}] head_404_data_files={acc.get('head_404_data_files')}")
    if require_nonempty:
        ac.check(
            acc.get("total_requests", 0) > 0 and offsets_ok and end_off > start_off,
            f"[{label}] janela obrigatória vazia",
        )
    if require_put:
        counts = acc.get("counts") or {}
        ac.check(counts.get("PUT_OBJECT", 0) > 0, f"[{label}] escrita obrigatória sem PUT_OBJECT")
        ac.check(acc.get("put_payload_bytes", 0) > 0, f"[{label}] escrita obrigatória com put_payload_bytes == 0")
    if collector is not None and offsets_ok:
        collector.append((label, acc))


def _check_warm_query_entry(
    ac: AuditCollector,
    label: str,
    qrec: Any,
    expected_reps: int,
    expected_rows: Any | None,
    window_collector: list[tuple[str, dict[str, Any]]] | None = None,
) -> None:
    if not isinstance(qrec, dict):
        ac.check(False, f"[{label}] entrada de consulta quente ausente")
        return
    raw_ms = qrec.get("warm_raw_ms")
    ac.check(
        isinstance(raw_ms, list) and len(raw_ms) == expected_reps and all(_is_pos_finite(v) for v in raw_ms),
        f"[{label}] warm_raw_ms inválido (esperado {expected_reps} floats > 0): {raw_ms}",
    )
    med = qrec.get("warm_median_ms")
    ac.check(_is_pos_finite(med), f"[{label}] warm_median_ms inválido: {med}")
    if isinstance(raw_ms, list) and len(raw_ms) == expected_reps and all(_is_pos_finite(v) for v in raw_ms) and _is_pos_finite(med):
        recalc_med = round(float(statistics.median(raw_ms)), 2)
        ac.check(
            abs(float(med) - recalc_med) <= 0.02,
            f"[{label}] warm_median_ms={med} diverge da mediana de warm_raw_ms={recalc_med}",
        )
    reps = qrec.get("warm_s3_reps")
    ac.check(isinstance(reps, list) and len(reps) == expected_reps, f"[{label}] warm_s3_reps len != {expected_reps}")
    if isinstance(reps, list):
        for r_i, racc in enumerate(reps):
            _check_s3_window(ac, f"{label}.rep{r_i}", racc, collector=window_collector)
        if reps:
            ac.check(qrec.get("warm_s3_last") == reps[-1], f"[{label}] warm_s3_last diverge da última repetição")
    rrows = qrec.get("result_rows")
    ac.check(isinstance(rrows, list) and len(rrows) > 0, f"[{label}] result_rows ausente ou vazio")
    if expected_rows is not None:
        ac.check(rrows == expected_rows, f"[{label}] result_rows divergem do oracle.json")


def _independent_count_files_hit(
    bounds: list[dict[str, Any]],
    dist: str,
    rows_requested: int,
    seed: int,
) -> tuple[int, int]:
    """Reconta arquivos atingidos e hits nos 50k mais novos usando bisect puro (independente de searchsorted)."""
    import numpy as np

    profile = get_scale("full32m")
    rng = np.random.default_rng(seed)
    n_total = bounds[-1]["hi"]
    pos = sample_positions_without_replacement(rng, n_total, rows_requested, dist, profile)
    newest_50k_hits = int(np.sum(pos >= (n_total - 50_000)))

    his = [int(b["hi"]) for b in bounds]
    los = [int(b["lo"]) for b in bounds]
    hit_files: set[int] = set()
    for p in pos:
        oid = int(p) + 1
        idx = bisect.bisect_left(his, oid)
        if idx >= len(bounds) or oid < los[idx] or oid > his[idx]:
            raise RuntimeError(f"ID {oid} fora das fronteiras reais")
        hit_files.add(idx)
    return len(hit_files), newest_50k_hits


def audit_sweep(ac: AuditCollector, sweep_path: Path, expected_code_sha: str) -> dict[str, Any] | None:
    if not sweep_path.exists():
        ac.check(False, f"[sweep] artefato ausente: {sweep_path}")
        return None
    d = json.loads(sweep_path.read_text(encoding="utf-8"))
    ac.check(d.get("contract_version") == CONTRACT_VERSION, f"[sweep] contract_version={d.get('contract_version')}")
    ac.check(d.get("code_sha256") == expected_code_sha, f"[sweep] code_sha256={d.get('code_sha256')} != congelado")
    imgs_sha = _check_images_map(ac, "sweep", d.get("running_container_images"))

    bounds = d.get("real_file_bounds") or []
    ac.check(len(bounds) == 64, f"[sweep] real_file_bounds tem {len(bounds)} arquivos != 64")
    if len(bounds) == 64:
        expected_lo = 1
        for i, b in enumerate(bounds):
            lo, hi, rows = int(b["lo"]), int(b["hi"]), int(b["rows"])
            ac.check(lo == expected_lo and hi >= lo and (hi - lo + 1) == rows, f"[sweep] fronteira inválida arq {i}: {b}")
            expected_lo = hi + 1
        ac.check(expected_lo - 1 == 32_000_000, f"[sweep] cobertura final={expected_lo - 1} != 32000000")

    pts = d.get("points") or []
    ac.check(len(pts) == len(EXPECTED_SWEEP_POINTS), f"[sweep] {len(pts)} pontos != {len(EXPECTED_SWEEP_POINTS)}")
    seen_pairs: set[tuple[str, int]] = set()
    for idx, (pt, (edist, ep, erows)) in enumerate(zip(pts, EXPECTED_SWEEP_POINTS)):
        label = f"sweep.pt[{idx}]"
        ac.check(pt.get("dist") == edist, f"[{label}] dist={pt.get('dist')} != {edist}")
        ac.check(abs(float(pt.get("p", -1)) - ep) <= 1e-12, f"[{label}] p={pt.get('p')} != {ep}")
        ac.check(int(pt.get("rows_requested", -1)) == erows, f"[{label}] rows_requested={pt.get('rows_requested')} != {erows}")
        ac.check(int(pt.get("rows_updated", -1)) == erows, f"[{label}] rows_updated != rows_requested")
        seen_pairs.add((str(pt.get("dist")), int(pt.get("rows_requested", -1))))

        # Recontagem independente via bisect puro (semente determinística de occupancy_sweep.py: SEED + 5000 + idx_1based)
        det_files, det_newest = _independent_count_files_hit(bounds, edist, erows, SEED + 5000 + idx + 1)
        ac.check(
            int(pt.get("deterministic_files_hit_on_real_bounds", -1)) == det_files,
            f"[{label}] deterministic_files_hit={pt.get('deterministic_files_hit_on_real_bounds')} != bisect={det_files}",
        )
        ac.check(
            int(pt.get("files_rewritten", -1)) == det_files,
            f"[{label}] files_rewritten={pt.get('files_rewritten')} != bisect={det_files}",
        )
        ac.check(
            int(pt.get("newest_50k_hits", -1)) == det_newest,
            f"[{label}] newest_50k_hits={pt.get('newest_50k_hits')} != bisect={det_newest}",
        )
        ac.check(isinstance(pt.get("theory_equal_partitions"), dict), f"[{label}] theory_equal_partitions ausente")
        ac.check(isinstance(pt.get("monte_carlo_real_bounds"), dict), f"[{label}] monte_carlo_real_bounds ausente")
        _check_s3_window(ac, f"{label}.s3", pt.get("s3_accounting"), require_nonempty=True, require_put=True)

    ac.check(len(seen_pairs) == len(EXPECTED_SWEEP_POINTS), f"[sweep] pares distintos={len(seen_pairs)} != {len(EXPECTED_SWEEP_POINTS)}")
    ac.ok(f"sweep ({sweep_path.name}): 11/11 pontos distintos, fronteiras contíguas e recontagem independente por bisect OK")
    return {
        "code_sha256": d.get("code_sha256"),
        "running_images_sha256": imgs_sha,
        "base_manifest_sha256": d.get("base_manifest_sha256"),
    }


def _reconcile_windows_with_raw_log(
    ac: AuditCollector,
    expected_id: str,
    log_path: Path,
    windows: list[tuple[str, dict[str, Any]]],
) -> tuple[bytes, list[tuple[int, int]]]:
    """Reconcilia cada janela publicada [start, end) diretamente contra os bytes descomprimidos do log bruto."""
    opener = gzip.open if log_path.suffix == ".gz" else open
    with opener(log_path, "rb") as fh:
        raw_bytes = fh.read()
    total_len = len(raw_bytes)
    ac.check(total_len > 0, f"[{expected_id}] proxy log vazio: {log_path}")

    distinct_nonempty: dict[tuple[int, int], tuple[str, dict[str, Any]]] = {}
    for label, acc in windows:
        st = int(acc["log_start_offset"])
        en = int(acc["log_end_offset"])
        ac.check(0 <= st <= en <= total_len, f"[{label}] offsets [{st}, {en}) fora do log ({total_len} B)")
        if not (0 <= st <= en <= total_len):
            continue
        start_boundary = st == 0 or raw_bytes[st - 1 : st] == b"\n"
        end_boundary = en == 0 or raw_bytes[en - 1 : en] == b"\n"
        ac.check(start_boundary and end_boundary, f"[{label}] offsets [{st}, {en}) não caem em fronteira de linha")
        if en > st:
            key = (st, en)
            if key not in distinct_nonempty:
                distinct_nonempty[key] = (label, acc)
        else:
            ac.check(int(acc.get("total_requests", -1)) == 0, f"[{label}] offset vazio mas total_requests={acc.get('total_requests')}")

    sorted_intervals = sorted(distinct_nonempty.keys())
    prev_end = -1
    for st, en in sorted_intervals:
        label, acc = distinct_nonempty[(st, en)]
        ac.check(st >= prev_end, f"[{label}] sobreposição de janela no log bruto: start={st} < prev_end={prev_end}")
        prev_end = max(prev_end, en)

        try:
            chunk = raw_bytes[st:en].decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            ac.check(False, f"[{label}] recorte bruto não é UTF-8 válido")
            continue
        recalc = parse_s3_jsonl_text(chunk, start_offset=st, end_offset=en)
        ac.check(recalc["parse_errors"] == 0, f"[{label}] parse_errors={recalc['parse_errors']} no recorte bruto")
        ac.check(
            recalc["total_requests"] == int(acc.get("total_requests", -1)),
            f"[{label}] total_requests bruto ({recalc['total_requests']}) != summary ({acc.get('total_requests')})",
        )
        ac.check(
            recalc["put_payload_bytes"] == int(acc.get("put_payload_bytes", -1)),
            f"[{label}] put_payload_bytes bruto ({recalc['put_payload_bytes']}) != summary ({acc.get('put_payload_bytes')})",
        )
        if "get_body_bytes" in acc:
            ac.check(
                recalc["get_body_bytes"] == int(acc.get("get_body_bytes", -1)),
                f"[{label}] get_body_bytes bruto ({recalc['get_body_bytes']}) != summary ({acc.get('get_body_bytes')})",
            )
        ac.check(
            recalc["http_errors_unexpected"] == 0,
            f"[{label}] recorte bruto contém {recalc['http_errors_unexpected']} erros HTTP inesperados",
        )
        ac.check(
            recalc["unknown_length_puts"] == 0,
            f"[{label}] recorte bruto contém unknown_length_puts={recalc['unknown_length_puts']}",
        )

    ac.ok(
        f"{expected_id} reconciliação bruta ({log_path.name}): {len(sorted_intervals)} janelas distintas não vazias sem sobreposição, "
        f"offsets, contagens e put_payload_bytes conferidos"
    )
    return raw_bytes, sorted_intervals


def audit_proxy_log_chronology(
    ac: AuditCollector,
    log_path: Path,
    published_intervals: list[tuple[int, int]] | None = None,
    raw_bytes: bytes | None = None,
) -> None:
    """Audita cronologicamente um access.jsonl(.gz) bruto:
    - Exige 0 erros de parse e 0 respostas 5xx no log inteiro.
    - Exclui UploadPart (PUT ?uploadId=...) de criação concluída: todo HEAD 404 em arquivo de dados
      só é válido se houver PUT sem uploadId= (<400) ou POST CompleteMultipartUpload (?uploadId= sem ?uploads, <400) POSTERIOR.
    - Rejeita 4xx inesperados (exceto probes HEAD 404, GET 404 _last_checkpoint e, quando estritamente fora
      das janelas publicadas, GET 400 documentados em delta_dv/_delta_log/00000000000000000101.json).
    """
    if raw_bytes is None:
        opener = gzip.open if log_path.suffix == ".gz" else open
        with opener(log_path, "rb") as fh:
            raw_bytes = fh.read()

    recs: list[tuple[int, int, dict[str, Any]]] = []
    parse_errs = 0
    pos = 0
    for raw_line in raw_bytes.splitlines(keepends=True):
        ln_start = pos
        pos += len(raw_line)
        ln_end = pos
        text = raw_line.decode("utf-8", errors="replace").strip()
        if not text:
            continue
        try:
            recs.append((ln_start, ln_end, json.loads(text)))
        except json.JSONDecodeError:
            parse_errs += 1
    ac.check(parse_errs == 0, f"[proxy-log:{log_path.name}] parse_errors={parse_errs}")

    # Índice do ÚLTIMO evento de criação efetivamente concluída (EXCLUINDO UploadPart!)
    last_create_idx: dict[str, int] = {}
    status_5xx: list[tuple[int, int, str]] = []
    unexpected_4xx: list[tuple[int, int, str, bool]] = []

    def _in_published(ln_start: int, ln_end: int) -> bool:
        if not published_intervals:
            return False
        # Busca binária nos intervalos ordenados e disjuntos
        idx_i = bisect.bisect_right(published_intervals, (ln_start, 1 << 62)) - 1
        if idx_i >= 0:
            ist, ien = published_intervals[idx_i]
            return ist <= ln_start and ln_end <= ien
        return False

    documented_400_outside = 0
    for idx, (ln_start, ln_end, r) in enumerate(recs):
        try:
            st = int(r["status"])
        except (KeyError, TypeError, ValueError):
            parse_errs += 1
            continue
        m = str(r.get("method", "")).upper()
        uri = str(r.get("uri", ""))
        parts = urlsplit(uri)
        up = parts.path
        qmap = parse_qs(parts.query, keep_blank_values=True)

        if st >= 500:
            status_5xx.append((idx, st, uri))
        elif st >= 400:
            is_head_404 = m == "HEAD" and st == 404
            is_last_cp_404 = m == "GET" and st == 404 and up.endswith("/_delta_log/_last_checkpoint")
            is_doc_delta_400 = (
                m == "GET"
                and st == 400
                and up.endswith("/delta_dv/_delta_log/00000000000000000101.json")
                and published_intervals is not None
                and not _in_published(ln_start, ln_end)
            )
            if is_doc_delta_400:
                documented_400_outside += 1
            elif not (is_head_404 or is_last_cp_404):
                unexpected_4xx.append((idx, st, uri, _in_published(ln_start, ln_end)))
            continue

        # Criação concluída: PUT sem uploadId (PutObject / CopyObject) ou POST CompleteMultipartUpload (uploadId sem partNumber e sem uploads)
        if m == "PUT" and "uploadId" not in qmap:
            last_create_idx[up] = idx
        elif m == "POST" and "uploadId" in qmap and "uploads" not in qmap:
            last_create_idx[up] = idx

    ac.check(parse_errs == 0, f"[proxy-log:{log_path.name}] linhas com status inválido={parse_errs}")
    ac.check(len(status_5xx) == 0, f"[proxy-log:{log_path.name}] {len(status_5xx)} respostas 5xx encontradas (ex.: {status_5xx[:3]})")
    ac.check(len(unexpected_4xx) == 0, f"[proxy-log:{log_path.name}] {len(unexpected_4xx)} respostas 4xx inesperadas (ex.: {unexpected_4xx[:3]})")

    out_of_order: list[tuple[int, str]] = []
    pre_put_valid = 0
    for idx, (_ls, _le, r) in enumerate(recs):
        if str(r.get("method", "")).upper() != "HEAD":
            continue
        try:
            st = int(r["status"])
        except (KeyError, TypeError, ValueError):
            continue
        if st != 404:
            continue
        up = urlsplit(str(r.get("uri", ""))).path
        if not any(up.endswith(ext) for ext in DATA_EXTS):
            continue
        if last_create_idx.get(up, -1) > idx:
            pre_put_valid += 1
        else:
            out_of_order.append((idx, up))

    ac.check(
        len(out_of_order) == 0,
        f"[proxy-log:{log_path.name}] {len(out_of_order)} eventos HEAD 404 em dados SEM criação concluída posterior (ex.: {out_of_order[:5]})",
    )
    extra = f", {documented_400_outside} GET 400 documentados fora das janelas" if documented_400_outside else ""
    ac.ok(
        f"proxy-log ({log_path.name}): {len(recs)} linhas, {pre_put_valid} HEAD 404 pré-PUT cronologicamente válidos, "
        f"0 fora de ordem, 0 5xx{extra}"
    )


def audit_cell(
    ac: AuditCollector,
    expected_id: str,
    summary_path: Path,
    results_dir: Path,
    expected_code_sha: str,
    require_oracle: bool = False,
    require_proxy_log: bool = False,
) -> dict[str, Any] | None:
    spec = EXPECTED_CELL_SPECS[expected_id]
    if not summary_path.exists():
        ac.check(False, f"[{expected_id}] summary.json ausente: {summary_path}")
        return None
    s = json.loads(summary_path.read_text(encoding="utf-8"))
    profile = get_scale(spec["scale"])
    windows: list[tuple[str, dict[str, Any]]] = []

    # 1. Identidade estrita pelo ID solicitado
    ac.check(s.get("run_id") == expected_id, f"[{expected_id}] run_id={s.get('run_id')} != {expected_id}")
    if spec.get("allow_custom_cell_none"):
        ac.check(s.get("cell") in (None, expected_id), f"[{expected_id}] cell={s.get('cell')}")
    else:
        ac.check(s.get("cell") == expected_id, f"[{expected_id}] cell={s.get('cell')} != {expected_id}")
    ac.check(s.get("contract_version") == CONTRACT_VERSION, f"[{expected_id}] contract_version={s.get('contract_version')}")
    ac.check(s.get("scale") == spec["scale"], f"[{expected_id}] scale={s.get('scale')} != {spec['scale']}")
    ac.check(s.get("dist") == spec["dist"], f"[{expected_id}] dist={s.get('dist')} != {spec['dist']}")
    ac.check(s.get("netem") == spec["netem"], f"[{expected_id}] netem={s.get('netem')} != {spec['netem']}")
    ac.check(s.get("pg_netem") == spec["pg_netem"], f"[{expected_id}] pg_netem={s.get('pg_netem')} != {spec['pg_netem']}")
    ac.check(bool(s.get("init_only")) is bool(spec["init_only"]), f"[{expected_id}] init_only diverge")
    ac.check(int(s.get("seed_offset", -1)) == spec["seed_offset"], f"[{expected_id}] seed_offset diverge")
    ac.check(list(s.get("expected_targets") or []) == spec["expected_targets"], f"[{expected_id}] expected_targets diverge")

    # 2. Proveniência e recálculo de fingerprint
    ac.check(s.get("code_sha256") == expected_code_sha, f"[{expected_id}] code_sha256={s.get('code_sha256')} != congelado")
    prov = s.get("provenance") or {}
    ac.check(prov.get("code_sha256") == expected_code_sha, f"[{expected_id}] provenance.code_sha256 diverge")
    imgs_sha = _check_images_map(ac, expected_id, prov.get("running_container_images"), prov.get("running_images_sha256"))
    recalc_fp = _recompute_run_fingerprint(s)
    ac.check(s.get("run_fingerprint") == recalc_fp, f"[{expected_id}] run_fingerprint={s.get('run_fingerprint')} != recalc={recalc_fp}")

    # Oráculo local obrigatório quando exigido ou presente
    oracle_local = results_dir / f"{spec['scale']}_{s.get('batch_suffix', spec['dist'])}" / "oracle.json"
    oracle_data = None
    if oracle_local.exists():
        oracle_data = json.loads(oracle_local.read_text(encoding="utf-8"))
        ac.check(oracle_data.get("base_manifest_sha256") == s.get("base_manifest_sha256"), f"[{expected_id}] oracle.base_manifest_sha256 diverge")
        ac.check(oracle_data.get("input_manifest_sha256") == s.get("input_manifest_sha256"), f"[{expected_id}] oracle.input_manifest_sha256 diverge")
        ac.check(isinstance(oracle_data.get("checkpoints_oracle"), dict), f"[{expected_id}] oracle.checkpoints_oracle ausente")
    elif require_oracle:
        ac.check(False, f"[{expected_id}] oracle.json obrigatório ausente no host: {oracle_local}")
    else:
        ac.warn(f"[{expected_id}] oracle.json não copiado no host ({oracle_local}); checksums conferidos apenas por EXCEPT ALL arquivado")

    # 3. Calibrações de rede (inicial + todas as retomadas) com faixas contratuais estritas
    s3_lo, s3_hi = NETEM_HEAD_BOUNDS_MS[spec["netem"]]
    pg_lo, pg_hi = PG_NETEM_BOUNDS_MS[spec["pg_netem"]]
    resume_cals = list(s.get("resume_calibrations") or [])
    for c_idx, cal in enumerate([s.get("network_calibration")] + resume_cals):
        clab = f"{expected_id}.calib[{c_idx}]"
        ac.check(isinstance(cal, dict), f"[{clab}] calibração ausente")
        if isinstance(cal, dict):
            h_ms = cal.get("head_median_ms")
            g_ms = cal.get("get_median_ms")
            p_ms = cal.get("pg_rtt_median_ms")
            ac.check(
                isinstance(h_ms, (int, float)) and s3_lo <= float(h_ms) <= s3_hi,
                f"[{clab}] head_median_ms={h_ms} fora da faixa [{s3_lo}, {s3_hi}] ms",
            )
            ac.check(_is_pos_finite(g_ms), f"[{clab}] get_median_ms inválido: {g_ms}")
            ac.check(
                isinstance(p_ms, (int, float)) and pg_lo <= float(p_ms) <= pg_hi,
                f"[{clab}] pg_rtt_median_ms={p_ms} fora da faixa [{pg_lo}, {pg_hi}] ms",
            )
            ac.check(cal.get("bulk_16mb_payload_reconciled") is True, f"[{clab}] bulk 16 MiB não reconciliado")
            ac.check(cal.get("bulk_16mb_get_sha256_match") is True, f"[{clab}] SHA-256 16 MiB falhou")
            ac.check(cal.get("bulk_16mb_measured_put_bytes") == 16_777_216, f"[{clab}] PUT != 16 MiB")
            ac.check(cal.get("bulk_16mb_measured_get_bytes") == 16_777_216, f"[{clab}] GET != 16 MiB")
            _check_s3_window(ac, f"{clab}.s3", cal.get("s3_accounting"), require_nonempty=True, collector=windows)
            _check_s3_window(ac, f"{clab}.bulk16m", cal.get("bulk_16mb_s3_accounting"), require_nonempty=True, require_put=True, collector=windows)
            bulk_acc = cal.get("bulk_16mb_s3_accounting") or {}
            ac.check(bulk_acc.get("put_payload_bytes") == 16_777_216, f"[{clab}.bulk16m] put_payload_bytes != 16 MiB")
            ac.check(bulk_acc.get("get_body_bytes") == 16_777_216, f"[{clab}.bulk16m] get_body_bytes != 16 MiB")

    # 4. Alvos completos, paridade física, lotes 1..K, VACUUMs, DVs, inlining e janelas
    targets = s.get("targets") or {}
    ac.check(set(targets.keys()) == set(LITERAL_7_TARGETS), f"[{expected_id}] conjunto de alvos incompleto: {sorted(targets.keys())}")

    sum_target_wall_s = sum(float((targets.get(t) or {}).get("total_target_wall_s", 0.0)) for t in LITERAL_7_TARGETS)
    root_wall_s = float(s.get("total_wall_s", 0.0))
    ac.check(_is_pos_finite(root_wall_s), f"[{expected_id}] total_wall_s inválido: {root_wall_s}")
    if sum_target_wall_s > 1.2 * root_wall_s:
        ac.check(
            len(resume_cals) > 0,
            f"[{expected_id}] sum(total_target_wall_s)={sum_target_wall_s:.1f}s >> total_wall_s={root_wall_s:.1f}s sem resume_calibrations",
        )

    init_live_sizes: dict[str, int] = {}
    init_med_rgs: dict[str, int] = {}

    for tname in LITERAL_7_TARGETS:
        trec = targets.get(tname)
        if not isinstance(trec, dict):
            continue
        ac.check(trec.get("run_fingerprint") == recalc_fp, f"[{expected_id}.{tname}] target.run_fingerprint diverge")
        ac.check(trec.get("code_sha256") == expected_code_sha, f"[{expected_id}.{tname}] target.code_sha256 diverge")
        ac.check(_is_pos_finite(trec.get("total_target_wall_s")), f"[{expected_id}.{tname}] total_target_wall_s inválido")

        # init com escrita obrigatória real no S3
        init_rec = trec.get("init") or {}
        _check_s3_window(ac, f"{expected_id}.{tname}.init", init_rec.get("s3_accounting"), require_nonempty=True, require_put=True, collector=windows)
        init_live = int((init_rec.get("active_snapshot") or {}).get("active_live_data_bytes", 0))
        ac.check(init_live > 0, f"[{expected_id}.{tname}] init active_live_data_bytes <= 0")
        init_live_sizes[tname] = init_live

        # Checkpoints exatos
        cps = trec.get("checkpoints") or {}
        ac.check(list(cps.keys()) == spec["expected_checkpoints"], f"[{expected_id}.{tname}] checkpoints={list(cps.keys())} != {spec['expected_checkpoints']}")

        # Parquet audit em cp=0
        pqa0 = (cps.get("0") or {}).get("parquet_audit") or {}
        codecs0 = pqa0.get("codecs") or []
        ac.check(len(codecs0) > 0 and all("ZSTD" in str(c).upper() for c in codecs0), f"[{expected_id}.{tname}] codecs cp=0 inválidos: {codecs0}")
        ac.check(int(pqa0.get("num_files", 0)) >= profile.num_base_files, f"[{expected_id}.{tname}] num_files cp=0={pqa0.get('num_files')} < {profile.num_base_files}")
        med_rg = int(pqa0.get("median_rg_rows", 0))
        ac.check(60_000 <= med_rg <= 220_000, f"[{expected_id}.{tname}] median_rg_rows cp=0={med_rg}")
        init_med_rgs[tname] = med_rg

        # Leituras em TODOS os checkpoints esperados
        for cp_key in spec["expected_checkpoints"]:
            cp_rec = cps.get(cp_key) or {}
            cold = cp_rec.get("duckdb_cold") or {}
            ac.check(set((cold.get("queries") or {}).keys()) == set(EXPECTED_QUERIES), f"[{expected_id}.{tname}.cp{cp_key}] cold queries incompletas")
            att_map = cold.get("attach_s3_by_query") or {}
            ac.check(set(att_map.keys()) == set(EXPECTED_QUERIES), f"[{expected_id}.{tname}.cp{cp_key}] attach_s3_by_query incompleto")

            ocp_entry = None
            oq: dict[str, Any] = {}
            if oracle_data is not None:
                oracle_cp_key = str(profile.commits) if cp_key == "post_compact" else cp_key
                ocp_entry = (oracle_data.get("checkpoints_oracle") or {}).get(oracle_cp_key)
                ac.check(
                    isinstance(ocp_entry, dict),
                    f"[{expected_id}.{tname}.cp{cp_key}] checkpoint '{oracle_cp_key}' ausente em oracle.json",
                )
                if isinstance(ocp_entry, dict):
                    oq = ocp_entry.get("queries") or {}
                    ac.check(set(oq.keys()) == set(EXPECTED_QUERIES), f"[{expected_id}.{tname}.cp{cp_key}] oracle queries incompletas")
                    expect_cksum = (profile.name == "dryrun") or (cp_key in ("0", str(profile.commits), "post_compact"))
                    if expect_cksum:
                        ac.check(
                            cold.get("checksum") == ocp_entry.get("checksum"),
                            f"[{expected_id}.{tname}.cp{cp_key}] cold checksum diverge/ausente frente ao oracle.json",
                        )

            for qname in EXPECTED_QUERIES:
                q_res = (cold.get("queries") or {}).get(qname) or {}
                ac.check(_is_pos_finite(q_res.get("cold_ms")), f"[{expected_id}.{tname}.cp{cp_key}.cold.{qname}] cold_ms inválido")
                ac.check(_is_pos_finite(q_res.get("total_client_ms")), f"[{expected_id}.{tname}.cp{cp_key}.cold.{qname}] total_client_ms inválido")
                if _is_pos_finite(q_res.get("cold_ms")) and _is_pos_finite(q_res.get("total_client_ms")):
                    exp_tot = float(q_res.get("discovery_ms", 0.0)) + float(q_res.get("attach_ms", 0.0)) + float(q_res["cold_ms"])
                    ac.check(
                        abs(float(q_res["total_client_ms"]) - exp_tot) <= 0.05,
                        f"[{expected_id}.{tname}.cp{cp_key}.cold.{qname}] total_client_ms diverge da soma",
                    )
                rrows = q_res.get("result_rows")
                ac.check(isinstance(rrows, list) and len(rrows) > 0, f"[{expected_id}.{tname}.cp{cp_key}.cold.{qname}] result_rows ausente/vazio")
                if oracle_data is not None and qname in oq:
                    ac.check(rrows == oq[qname], f"[{expected_id}.{tname}.cp{cp_key}.cold.{qname}] result_rows divergem do oracle.json")
                _check_s3_window(ac, f"{expected_id}.{tname}.cp{cp_key}.cold.{qname}", q_res.get("cold_s3"), collector=windows)
                _check_s3_window(ac, f"{expected_id}.{tname}.cp{cp_key}.attach.{qname}", att_map.get(qname), collector=windows)

            for mode_k in ("duckdb_warm_nocache", "duckdb_warm_cached"):
                wm = cp_rec.get(mode_k) or {}
                _check_s3_window(ac, f"{expected_id}.{tname}.cp{cp_key}.{mode_k}.attach", wm.get("attach_s3"), collector=windows)
                wqs = wm.get("queries") or {}
                ac.check(set(wqs.keys()) == set(EXPECTED_QUERIES), f"[{expected_id}.{tname}.cp{cp_key}.{mode_k}] warm queries incompletas")
                for qname in EXPECTED_QUERIES:
                    _check_warm_query_entry(
                        ac,
                        f"{expected_id}.{tname}.cp{cp_key}.{mode_k}.{qname}",
                        wqs.get(qname),
                        profile.read_reps,
                        oq.get(qname) if oracle_data is not None else None,
                        window_collector=windows,
                    )

            # Spark native reads obrigatórios em cp=0 e cp=K (e validados sempre que presentes)
            sr = cp_rec.get("spark_read")
            if tname in SPARK_TARGETS and cp_key in ("0", str(profile.commits), "post_compact"):
                ac.check(isinstance(sr, dict) and set((sr.get("queries") or {}).keys()) == set(EXPECTED_QUERIES), f"[{expected_id}.{tname}.cp{cp_key}] spark_read ausente/incompleto")
            if isinstance(sr, dict):
                if oracle_data is not None and isinstance(ocp_entry, dict) and sr.get("checksum") is not None:
                    ac.check(sr.get("checksum") == ocp_entry.get("checksum"), f"[{expected_id}.{tname}.cp{cp_key}.spark] checksum diverge do oracle.json")
                for qname in EXPECTED_QUERIES:
                    sq = (sr.get("queries") or {}).get(qname) or {}
                    _check_s3_window(ac, f"{expected_id}.{tname}.cp{cp_key}.spark.{qname}.cold", sq.get("cold_s3"), collector=windows)
                    _check_warm_query_entry(
                        ac,
                        f"{expected_id}.{tname}.cp{cp_key}.spark.{qname}",
                        sq,
                        profile.read_reps,
                        oq.get(qname) if oracle_data is not None else None,
                        window_collector=windows,
                    )

            # Delta reader mode comparison obrigatório em cp=K para delta_cow e delta_dv
            if not spec["init_only"] and tname.startswith("delta_") and cp_key == str(profile.commits):
                dmc = cp_rec.get("delta_reader_mode_comparison")
                ac.check(isinstance(dmc, dict) and set(dmc.keys()) == {"scan", "attach", "attach_pin"}, f"[{expected_id}.{tname}.cp{cp_key}] delta_reader_mode_comparison ausente/incompleto")
                if isinstance(dmc, dict):
                    for mname, mrec in dmc.items():
                        _check_s3_window(ac, f"{expected_id}.{tname}.dmc.{mname}.attach", mrec.get("attach_s3"), collector=windows)
                        for qname in EXPECTED_QUERIES:
                            _check_warm_query_entry(
                                ac,
                                f"{expected_id}.{tname}.dmc.{mname}.{qname}",
                                (mrec.get("queries") or {}).get(qname),
                                profile.read_reps,
                                oq.get(qname) if oracle_data is not None else None,
                                window_collector=windows,
                            )

            # EXCEPT ALL obrigatório em cp=K e post_compact
            if not spec["init_only"] and cp_key in (str(profile.commits), "post_compact"):
                ea = cold.get("except_all")
                ac.check(
                    isinstance(ea, dict) and ea.get("exact_match") is True and ea.get("extra_in_target") == 0 and ea.get("missing_in_target") == 0,
                    f"[{expected_id}.{tname}.cp{cp_key}] EXCEPT ALL falhou/ausente: {ea}",
                )

        if spec["init_only"]:
            continue

        # Lotes 1..K completos sem lacunas + VACUUMs obrigatórios no delta_cow + inlining PG
        seen_batches: list[int] = []
        vacuum_batches: list[int] = []
        segs = trec.get("merge_segments") or []
        for seg_idx, seg in enumerate(segs):
            for b in seg.get("batches") or []:
                bno = int(b["batch"])
                seen_batches.append(bno)
                if tname == "ducklake_inline":
                    _check_s3_window(ac, f"{expected_id}.{tname}.b{bno}", b.get("s3_accounting"), require_nonempty=False, require_put=False, collector=windows)
                    ac.check((b.get("s3_accounting") or {}).get("put_payload_bytes", -1) == 0, f"[{expected_id}.{tname}.b{bno}] put_payload_bytes != 0")
                    ac.check((b.get("pg_accounting") or {}).get("wal_bytes_delta", 0) > 0, f"[{expected_id}.{tname}.b{bno}] PG WAL == 0")
                else:
                    _check_s3_window(ac, f"{expected_id}.{tname}.b{bno}", b.get("s3_accounting"), require_nonempty=True, require_put=True, collector=windows)

                if tname == "delta_cow" and bno % profile.cow_vacuum_interval == 0:
                    ac.check(b.get("cow_vacuumed") is True and float(b.get("cow_vacuum_s", 0.0)) > 0.0, f"[{expected_id}.delta_cow.b{bno}] VACUUM obrigatório ausente")
                    _check_s3_window(ac, f"{expected_id}.delta_cow.b{bno}.vacuum", b.get("cow_vacuum_s3"), require_nonempty=True, collector=windows)
                    vacuum_batches.append(bno)

                if tname == "ducklake_puffin":
                    pg_a = b.get("pg_accounting") or {}
                    ac.check(pg_a.get("inlined_data_rows_active_after") == 0, f"[{expected_id}.ducklake_puffin.b{bno}] controle negativo inlining falhou: {pg_a.get('inlined_data_rows_active_after')}")

            # DVs por segmento
            snap = seg.get("active_snapshot") or {}
            if tname == "delta_dv":
                ac.check(snap.get("active_delete_vectors", 0) > 0, f"[{expected_id}.delta_dv.seg{seg_idx}] sem DVs")
                ac.check(snap.get("unresolved_delete_files", 1) == 0, f"[{expected_id}.delta_dv.seg{seg_idx}] unresolved_delete_files != 0")
                ac.check(
                    snap.get("active_delete_blob_bytes") == snap.get("active_delete_inline_bytes", -1) + snap.get("active_delete_external_blob_bytes", -1),
                    f"[{expected_id}.delta_dv.seg{seg_idx}] blob != inline + external",
                )
            elif tname.startswith("iceberg_"):
                ac.check(snap.get("active_delete_vectors", 0) > 0, f"[{expected_id}.{tname}.seg{seg_idx}] sem deletes")
                ac.check(snap.get("inconsistent_file_sizes", 1) == 0, f"[{expected_id}.{tname}.seg{seg_idx}] inconsistent_file_sizes != 0")
                ac.check(snap.get("invalid_v3_descriptors", 1) == 0, f"[{expected_id}.{tname}.seg{seg_idx}] invalid_v3_descriptors != 0")
                ac.check(snap.get("overlapping_v3_blobs", 1) == 0, f"[{expected_id}.{tname}.seg{seg_idx}] overlapping_v3_blobs != 0")
                ac.check(snap.get("s3_physical_reconciliation_mismatches", 1) == 0, f"[{expected_id}.{tname}.seg{seg_idx}] s3_physical_reconciliation_mismatches != 0")
            elif tname == "ducklake_puffin":
                ac.check(snap.get("active_delete_blob_bytes") is None and snap.get("active_delete_blob_bytes_available") is False, f"[{expected_id}.ducklake_puffin.seg{seg_idx}] blob_bytes deveria ser None")
                ac.check(snap.get("active_delete_physical_files", 0) > 0, f"[{expected_id}.ducklake_puffin.seg{seg_idx}] sem .puffin ativos")

        ac.check(seen_batches == list(range(1, profile.commits + 1)), f"[{expected_id}.{tname}] lotes={len(seen_batches)} != 1..{profile.commits}")
        if tname == "delta_cow":
            expected_vacs = list(range(profile.cow_vacuum_interval, profile.commits + 1, profile.cow_vacuum_interval))
            ac.check(vacuum_batches == expected_vacs, f"[{expected_id}.delta_cow] VACUUMs={vacuum_batches} != {expected_vacs}")

        # Controle positivo de inlining pré-compactação e zero pós-compactação
        comp = trec.get("compaction") or {}
        _check_s3_window(ac, f"{expected_id}.{tname}.compaction", comp.get("s3_accounting"), require_nonempty=True, collector=windows)
        if tname == "ducklake_inline":
            last_pg = (segs[-1]["batches"][-1].get("pg_accounting") or {}) if (segs and segs[-1].get("batches")) else {}
            ac.check(last_pg.get("inlined_data_rows_active_after", 0) > 0, f"[{expected_id}.ducklake_inline] controle positivo inlining falhou")
            comp_pg = comp.get("pg_accounting") or {}
            ac.check(comp_pg.get("inlined_data_rows_active_after") == 0, f"[{expected_id}.ducklake_inline] linhas inlined não zeraram pós-compactação")
        if tname in ("delta_dv", "iceberg_v2_mor", "iceberg_v3_dv", "iceberg_v3_s3a", "ducklake_puffin"):
            ac.check(comp.get("active_delete_files_after") == 0 and comp.get("active_delete_vectors_after") == 0, f"[{expected_id}.{tname}] DVs não zeraram pós-compactação")

    # Paridade entre os 7 alvos em cp=0
    if len(init_live_sizes) == 7 and len(init_med_rgs) == 7:
        live_spread = (max(init_live_sizes.values()) - min(init_live_sizes.values())) / min(init_live_sizes.values())
        rg_ratio = max(init_med_rgs.values()) / min(init_med_rgs.values())
        ac.check(live_spread <= 0.08, f"[{expected_id}] amplitude bytes vivos={live_spread:.4f} > 0.08")
        ac.check(rg_ratio <= 1.15, f"[{expected_id}] razão median_rg_rows={rg_ratio:.4f} > 1.15")

    # Reconciliação automática contra access.jsonl.gz local (quando existe ou é obrigatório)
    local_log = results_dir / expected_id / "access.jsonl.gz"
    if local_log.exists():
        raw_bytes, pub_intervals = _reconcile_windows_with_raw_log(ac, expected_id, local_log, windows)
        audit_proxy_log_chronology(ac, local_log, published_intervals=pub_intervals, raw_bytes=raw_bytes)
    elif require_proxy_log:
        ac.check(False, f"[{expected_id}] access.jsonl.gz obrigatório ausente: {local_log}")

    ac.ok(
        f"{expected_id}: identidade estrita, fingerprint, faixas RTT, 7 alvos, paridade RG/bytes, "
        f"{'cp=0' if spec['init_only'] else f'lotes 1..{profile.commits}, VACUUMs, DVs, inlining, oráculo e EXCEPT ALL'} OK"
    )
    return {
        "code_sha256": s.get("code_sha256"),
        "running_images_sha256": imgs_sha,
        "base_manifest_sha256": s.get("base_manifest_sha256"),
        "scale": spec["scale"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Auditor independente de artefatos v1.3 (fora de TRACKED_GLOBS).")
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument("--expected-code-sha256", default=FROZEN_CODE_SHA256)
    parser.add_argument("--require-four-gates", action="store_true", help="Exige os 4 gates oficiais (2 dry-runs + sweep + init_parity) juntos.")
    parser.add_argument(
        "--require-article-v1-pack",
        action="store_true",
        help="Exige o pacote completo do Artigo v1: 8 artefatos + 4 oráculos + 4 logs brutos access.jsonl.gz reconciliados.",
    )
    parser.add_argument("--proxy-log", type=Path, action="append", default=[], help="Caminho extra para access.jsonl(.gz) para auditoria cronológica standalone.")
    args = parser.parse_args()

    ac = AuditCollector()

    # 1. Confirma integridade da árvore congelada local
    local_fp = compute_code_fingerprint(ROOT)
    ac.check(
        local_fp["code_sha256"] == args.expected_code_sha256,
        f"[tree] code_sha256 local ({local_fp['code_sha256']}) != congelado ({args.expected_code_sha256})",
    )
    ac.ok(f"árvore local: code_sha256={local_fp['code_sha256']} ({local_fp['file_count']} arquivos rastreados)")

    # 2. Audita sweep v1.3
    metas: dict[str, dict[str, Any]] = {}
    sweep_meta = audit_sweep(ac, args.results_dir / "occupancy_sweep_32m_v13.json", args.expected_code_sha256)
    if sweep_meta:
        metas["occupancy_sweep_32m_v13"] = {**sweep_meta, "scale": "full32m"}

    # 3. Seleciona células exigidas/presentes
    required_cells: set[str] = set()
    if args.require_four_gates:
        required_cells.update({"v13_dryrun_uniform_0ms", "v13_dryrun_lomax_25ms", "v13_full32m_init_parity"})
    if args.require_article_v1_pack:
        required_cells.update(ARTICLE_V1_CELLS)

    for cid in EXPECTED_CELL_SPECS:
        spath = args.results_dir / cid / "summary.json"
        if spath.exists() or cid in required_cells:
            req_ora = args.require_article_v1_pack or (args.require_four_gates and cid in required_cells)
            req_log = args.require_article_v1_pack and (cid in ARTICLE_V1_PROXY_LOG_CELLS)
            m = audit_cell(
                ac,
                cid,
                spath,
                args.results_dir,
                args.expected_code_sha256,
                require_oracle=req_ora,
                require_proxy_log=req_log,
            )
            if m:
                metas[cid] = m

    if args.require_article_v1_pack:
        expected_set = {"occupancy_sweep_32m_v13", *ARTICLE_V1_CELLS}
        ac.check(expected_set.issubset(metas.keys()), f"[pack] artefatos ausentes no pacote Artigo v1: {sorted(expected_set - set(metas.keys()))}")

    # 4. Coerência cruzada global entre TODOS os artefatos auditados
    if metas:
        codes = {k: v["code_sha256"] for k, v in metas.items()}
        imgs = {k: v["running_images_sha256"] for k, v in metas.items()}
        bases_32m = {k: v["base_manifest_sha256"] for k, v in metas.items() if v.get("scale") == "full32m"}
        ac.check(len(set(codes.values())) == 1, f"[cross] code_sha256 divergentes: {codes}")
        ac.check(len(set(imgs.values())) == 1, f"[cross] running_images_sha256 divergentes: {imgs}")
        if bases_32m:
            ac.check(len(set(bases_32m.values())) == 1, f"[cross] base_manifest_sha256 32M divergentes: {bases_32m}")
        ac.ok(
            f"coerência cruzada ({len(metas)} artefatos): mesmo code_sha256, mesmo running_images_sha256 "
            f"e mesmo base_manifest_sha256 em {len(bases_32m)} artefatos 32M"
        )

    # 5. Logs extras explícitos via --proxy-log
    for plog in args.proxy_log:
        if not plog.exists():
            ac.check(False, f"[proxy-log] arquivo ausente: {plog}")
        else:
            audit_proxy_log_chronology(ac, plog)

    print("=== AUDITORIA INDEPENDENTE v1.3 ===")
    for p in ac.passes:
        print(f"  [OK]   {p}")
    for w in ac.warnings:
        print(f"  [WARN] {w}")
    for f in ac.failures:
        print(f"  [FAIL] {f}")
    print(f"Resumo: {len(ac.passes)} OK | {len(ac.warnings)} WARN | {len(ac.failures)} FAIL")
    return 0 if not ac.failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
