"""Suíte de validação científica do Contrato Experimental v1.3 (zero falsos positivos).

Estrutura:
1. Testes unitários determinísticos (12 testes, executam 100% no host sem VM):
   Lomax, Yao exato + extremos de domínio, Monte Carlo 9º arquivo + rejeição de lacunas,
   Z85 oficial do Delta, Iceberg v2/v3 compartilhado + rejeição de v3 inválido,
   parser S3 v1.3 completo (ListParts, location, POST_OTHER, HEAD 404 data, PUT 503, aws-chunked,
   decoded_len malformado), cleanup allowlist, proveniência + guardião de --resume,
   imutabilidade de --cell, fail-fast de calibração, manifestos não circulares e analisadores 6–8.
2. Testes de aceite de execução (`BENCH_RUN_ID`):
   identidade da célula, 5 containers reais, paridade de row groups entre formatos (<= 1.15x),
   reconciliação de DVs, controle positivo E negativo de inlining no PG, EXCEPT ALL e
   100% das janelas S3 obrigatórias presentes e limpas (incluindo delta_reader_mode_comparison e VACUUM).
3. Testes de aceite da Célula 0 (`BENCH_SWEEP_PATH`) e coerência cruzada dos gates (`BENCH_VERIFY_GATE_SET=1`).
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import numpy as np
import pytest

from bench.analyze_experiments import fit_rtt_interaction_ols, summarize_replicates_values
from bench.cleanup_run import validate_deletable_prefix
from bench.compaction_tstar import compute_cycle_cost_curve
from bench.config import (
    CELL_MANIFESTS,
    CONTRACT_VERSION,
    NETEM_HEAD_BOUNDS_MS,
    PG_NETEM_BOUNDS_MS,
    TARGET_ROW_GROUP_BYTES,
    get_scale,
)
from bench.dv_utils import delta_dv_rel_path, summarize_iceberg_delete_descriptors
from bench.orchestrate import resolve_cli_cell_config, validate_network_calibration_or_fail
from bench.provenance import EXPECTED_CONTAINERS, compute_code_fingerprint, verify_resume_compatibility
from bench.s3_accounting import parse_s3_jsonl_text
from bench.sampling import (
    count_deterministic_files_hit,
    expected_files_hit_generalized,
    sample_positions_without_replacement,
    simulate_files_hit_on_bounds,
    validate_file_bounds,
)

RESULTS = Path("/results")
RUN_ID = os.environ.get("BENCH_RUN_ID", "")
SWEEP_PATH = os.environ.get("BENCH_SWEEP_PATH", "")
VERIFY_GATE_SET = os.environ.get("BENCH_VERIFY_GATE_SET", "") == "1"

# Conjunto literal independente (não circular com bench.config.ALL_TARGETS!)
LITERAL_7_TARGETS = {
    "delta_cow",
    "delta_dv",
    "iceberg_v2_mor",
    "iceberg_v3_dv",
    "iceberg_v3_s3a",
    "ducklake_puffin",
    "ducklake_inline",
}


# ---------------------------------------------------------------------------
# 1. Testes unitários independentes (sempre rodam no host!)
# ---------------------------------------------------------------------------

def test_lomax_sampler_hits_newest_50k_rows_without_np_unique_bias():
    profile = get_scale("full32m")
    rng = np.random.default_rng(12345)
    pick_n = profile.updates_per_batch + profile.deletes_per_batch
    pos = sample_positions_without_replacement(rng, profile.base_rows, pick_n, "lomax_recency", profile)

    assert len(pos) == pick_n
    assert len(np.unique(pos)) == pick_n
    newest_50k = int(np.sum(pos >= (profile.base_rows - 50_000)))
    assert newest_50k > 5_000
    median_age = float(np.median((profile.base_rows - 1) - pos))
    assert median_age < 300_000


def test_yao_exact_hypergeometric_and_extreme_domain_guards():
    profile = get_scale("full32m")
    u64 = expected_files_hit_generalized(profile, "uniform", 64)
    assert u64["method"] == "yao_exact_hypergeometric"
    assert abs(float(u64["expected_files_hit"]) - 40.6409) < 0.002
    assert abs(float(u64["std_files"]) - 2.4981) < 0.002
    assert float(u64["pair_covariance"]) < 0.0

    # Extremos exatos (zero cancelamento numérico em lgamma!)
    u0 = expected_files_hit_generalized(profile, "uniform", 0)
    assert u0["expected_files_hit"] == 0.0 and u0["std_files"] == 0.0
    u1 = expected_files_hit_generalized(profile, "uniform", 1)
    assert u1["expected_files_hit"] == 1.0 and u1["std_files"] == 0.0
    u1_100m = expected_files_hit_generalized(get_scale("scale100m"), "uniform", 1)
    assert u1_100m["expected_files_hit"] == 1.0 and u1_100m["std_files"] == 0.0

    # Guardas de domínio
    with pytest.raises(ValueError):
        expected_files_hit_generalized(profile, "uniform", profile.base_rows + 1)
    with pytest.raises(ValueError):
        expected_files_hit_generalized(profile, "uniform", -1)
    with pytest.raises(ValueError):
        expected_files_hit_generalized(profile, "uniform", 64, num_files=63)


def test_monte_carlo_real_bounds_strict_9th_file_and_gap_rejection():
    """Fixture corrigida: arquivo 55 termina em 28.050.000 -> janela quente [28.000.001..32M] cruza para 9 arquivos."""
    profile = get_scale("full32m")
    # 0..54: 55 arquivos de 500k -> terminam em 27.500.000
    # 55 (9º a partir do fim): 550k -> [27.500.001..28.050.000] (50k linhas dentro da janela quente!)
    # 56: 450k -> [28.050.001..28.500.000]; 57..63: 7 arquivos de 500k -> terminam em 32.000.000
    bounds: list[tuple[int, int]] = []
    cur = 1
    for i in range(64):
        sz = 550_000 if i == 55 else (450_000 if i == 56 else 500_000)
        bounds.append((cur, cur + sz - 1))
        cur += sz
    assert bounds[55][1] == 28_050_000
    assert bounds[-1][1] == profile.base_rows

    mc = simulate_files_hit_on_bounds(profile, "lomax_recency", 64_000, bounds, n_trials=40, seed=77)
    assert float(mc["expected_files_hit"]) > 8.5, f"Esperado ~9 arquivos atingidos, obtido {mc}"

    # Determinístico direto
    sample_ids = np.array([28_000_001, 28_050_001, 32_000_000], dtype=np.int64)
    assert count_deterministic_files_hit(sample_ids, bounds, profile.base_rows) == 3

    # Rejeição de lacunas e IDs fora de faixa (sem clip silencioso!)
    bad_gap = list(bounds)
    bad_gap[10] = (bad_gap[10][0], bad_gap[10][1] - 5)
    with pytest.raises(ValueError):
        validate_file_bounds(bad_gap, profile.base_rows)
    with pytest.raises(ValueError):
        count_deterministic_files_hit(np.array([profile.base_rows + 1], dtype=np.int64), bounds, profile.base_rows)


def test_delta_z85_official_protocol_vector_and_storage_types():
    """Valida o vetor oficial do Delta Protocol Specification e casos u/p/i."""
    assert (
        delta_dv_rel_path("u", "ab^-aqEH.-t@S}K{vb[*k^")
        == "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
    )
    assert (
        delta_dv_rel_path("u", "^-aqEH.-t@S}K{vb[*k^")
        == "deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
    )
    assert delta_dv_rel_path("i", "inline-bytes") is None
    assert delta_dv_rel_path("p", "s3://other-bucket/dv/custom.bin") == "s3://other-bucket/dv/custom.bin"
    with pytest.raises(ValueError):
        delta_dv_rel_path("u", "short")
    with pytest.raises(ValueError):
        delta_dv_rel_path("x", "anything")


def test_iceberg_delete_descriptors_shared_puffin_and_invalid_v3_rejection():
    """Regressão permanente contra dupla contagem de Puffin e descritor v3 inválido sem comprimento."""
    s3_sizes = {"runs_iceberg/ns/t/data/p1.puffin": 100, "runs_iceberg/ns/t/data/d1.parquet": 100}
    shared_v3 = [
        {
            "file_path": "s3://lakehouse-bench/runs_iceberg/ns/t/data/p1.puffin",
            "content_offset": 4, "content_size_in_bytes": 40, "file_size_in_bytes": 100, "record_count": 10,
        },
        {
            "file_path": "s3://lakehouse-bench/runs_iceberg/ns/t/data/p1.puffin",
            "content_offset": 44, "content_size_in_bytes": 30, "file_size_in_bytes": 100, "record_count": 7,
        },
    ]
    res_v3 = summarize_iceberg_delete_descriptors(shared_v3, format_version=3, s3_key_sizes=s3_sizes)
    assert res_v3["active_delete_vectors"] == 2
    assert res_v3["active_delete_blob_bytes"] == 70
    assert res_v3["active_delete_physical_files"] == 1
    assert res_v3["active_delete_physical_bytes"] == 100
    assert res_v3["invalid_v3_descriptors"] == 0
    assert res_v3["overlapping_v3_blobs"] == 0
    assert res_v3["s3_physical_reconciliation_mismatches"] == 0

    # Descritor v3 incompleto (sem content_size_in_bytes) DEVE ser sinalizado, nunca fazer fallback!
    bad_v3 = [
        {
            "file_path": "s3://lakehouse-bench/runs_iceberg/ns/t/data/p1.puffin",
            "content_offset": None, "content_size_in_bytes": None, "file_size_in_bytes": 100, "record_count": 5,
        }
    ]
    res_bad = summarize_iceberg_delete_descriptors(bad_v3, format_version=3, s3_key_sizes=s3_sizes)
    assert res_bad["invalid_v3_descriptors"] == 1
    assert res_bad["active_delete_blob_bytes"] == 0

    # Iceberg v2 position-delete Parquet inteiro
    v2_rows = [
        {
            "file_path": "s3://lakehouse-bench/runs_iceberg/ns/t/data/d1.parquet",
            "content_offset": None, "content_size_in_bytes": None, "file_size_in_bytes": 100, "record_count": 12,
        }
    ]
    res_v2 = summarize_iceberg_delete_descriptors(v2_rows, format_version=2, s3_key_sizes=s3_sizes)
    assert res_v2["active_delete_vectors"] == 1
    assert res_v2["active_delete_blob_bytes"] == 100
    assert res_v2["active_delete_physical_bytes"] == 100
    assert res_v2["invalid_v3_descriptors"] == 0


def test_s3_parser_v13_fixtures_classification_errors_aws_chunked_and_503():
    base_rec = {
        "req_bytes": 500, "content_length": "0", "decoded_len": "", "content_encoding": "",
        "transfer_encoding": "", "copy_source": "", "resp_bytes": 200, "body_bytes": 0, "duration_s": 0.005,
    }
    lines = [
        # 1. PUT Parquet normal (1000B)
        json.dumps({**base_rec, "method": "PUT", "uri": "/b/data/f1.parquet", "status": 200, "req_bytes": 1400, "decoded_len": "1000", "content_length": "1020"}),
        # 2. PUT Puffin (500B)
        json.dumps({**base_rec, "method": "PUT", "uri": "/b/data/d1.puffin", "status": 200, "req_bytes": 900, "content_length": "500"}),
        # 3. GET ListParts (?uploadId=x -> LIST, não GET)
        json.dumps({**base_rec, "method": "GET", "uri": "/b/data/f2.parquet?uploadId=abc", "status": 200}),
        # 4. GET bucket ?location -> GET_BUCKET_META (não LIST)
        json.dumps({**base_rec, "method": "GET", "uri": "/b?location", "status": 200}),
        # 5. POST ?delete -> DELETE_BATCH ($0, fora de put_payload_bytes)
        json.dumps({**base_rec, "method": "POST", "uri": "/b?delete", "status": 200, "content_length": "800", "req_bytes": 1200}),
        # 6. POST desconhecido -> POST_OTHER (nunca PUT_OBJECT)
        json.dumps({**base_rec, "method": "POST", "uri": "/b/data/f1.parquet?select", "status": 200, "content_length": "150", "req_bytes": 600}),
        # 7. HEAD 404 em arquivo .parquet ausente (sem PUT) -> erro inesperado + head_404_data_files == 1!
        json.dumps({**base_rec, "method": "HEAD", "uri": "/b/data/missing.parquet", "status": 404}),
        # 7b. HEAD 404 de pré-checagem S3A seguido de PUT 200 no mesmo URI (/b/data/f1.parquet) -> probe pré-PUT esperado!
        json.dumps({**base_rec, "method": "HEAD", "uri": "/b/data/f1.parquet", "status": 404}),
        # 8. HEAD 404 em marcador de diretório -> probe esperado
        json.dumps({**base_rec, "method": "HEAD", "uri": "/b/runs/dir/", "status": 404}),
        # 9. PUT 503 -> failed_put_bytes (NÃO entra em put_payload_bytes nem em tarifa AWS!)
        json.dumps({**base_rec, "method": "PUT", "uri": "/b/data/fail.parquet", "status": 503, "content_length": "2048", "req_bytes": 2400}),
        # 10. decoded_len malformado ("invalid") -> parse_errors += 1
        json.dumps({**base_rec, "method": "PUT", "uri": "/b/data/badlen.parquet", "status": 200, "decoded_len": "invalid", "content_length": "100", "req_bytes": 500}),
        # 11. aws-chunked sem decoded_len -> unknown_length_puts == 1
        json.dumps({**base_rec, "method": "PUT", "uri": "/b/data/chunked.bin", "status": 200, "content_encoding": "aws-chunked", "content_length": "777", "decoded_len": "", "req_bytes": 1100}),
        # 12. URI vazio -> parse_errors += 1
        json.dumps({**base_rec, "method": "GET", "uri": "", "status": 200}),
    ]
    res = parse_s3_jsonl_text("\n".join(lines), start_offset=0, end_offset=5000, log_missing=False)
    assert res["counts"]["LIST"] == 1
    assert res["counts"]["GET_BUCKET_META"] == 1
    assert res["counts"]["DELETE_BATCH"] == 1
    assert res["counts"]["POST_OTHER"] == 1
    assert res["head_404_data_files"] == 1
    assert res["head_404_pre_put_probe_count"] == 1
    assert res["head_404_probe_count"] == 1
    assert res["http_503_count"] == 1
    assert res["http_errors_unexpected"] == 2  # missing.parquet 404 + fail.parquet 503
    assert res["failed_put_bytes"] == 2048
    assert res["put_payload_bytes"] == 1600  # 1000 + 500 + 100 (sem 2048 do 503, sem 777 aws-chunked, sem 800 delete)
    assert res["put_bytes_by_ext"][".parquet"] == 1100
    assert res["put_bytes_by_ext"][".puffin"] == 500
    assert res["unknown_length_puts"] == 1
    assert res["aws_chunked_puts"] == 1
    assert res["parse_errors"] == 2  # decoded_len="invalid" + uri=""


def test_cleanup_run_allowlist_protects_datasets_even_short_prefixes():
    for bad in ("", "/", "d", "data", "datasets", "datasets/", "datasets/full32m/base/", "results/"):
        with pytest.raises(ValueError):
            validate_deletable_prefix(bad)
    assert validate_deletable_prefix("runs/v13_dryrun_uniform_0ms/") == "runs/v13_dryrun_uniform_0ms/"
    assert validate_deletable_prefix("runs_iceberg/x/") == "runs_iceberg/x/"


def test_provenance_fingerprint_and_resume_guard():
    root = Path(__file__).resolve().parents[1]
    fp1 = compute_code_fingerprint(root)
    fp2 = compute_code_fingerprint(root)
    assert fp1["code_sha256"] == fp2["code_sha256"]
    assert fp1["file_count"] >= 12

    ok = {"run_fingerprint": "aaa", "targets": {"delta_cow": {"run_fingerprint": "aaa"}}}
    verify_resume_compatibility(ok, "aaa")
    with pytest.raises(RuntimeError):
        verify_resume_compatibility(ok, "bbb")


def test_cli_cell_immutability_rejects_overrides():
    base_ns = argparse.Namespace(
        cell="v13_dryrun_uniform_0ms", scale=None, dist=None, netem=None, pg_netem=None,
        targets=None, init_only=False, seed_offset=None, run_id=None,
    )
    cfg = resolve_cli_cell_config(base_ns)
    assert cfg["cell"] == "v13_dryrun_uniform_0ms"
    assert cfg["netem"] == "off"
    assert set(cfg["targets"]) == LITERAL_7_TARGETS

    bad_ns = argparse.Namespace(**{**vars(base_ns), "netem": "25ms"})
    with pytest.raises(ValueError, match="imutável"):
        resolve_cli_cell_config(bad_ns)


def test_calibration_fail_fast_rejects_bad_rtt_or_unreconciled_16mb():
    clean_acc = {
        "log_missing": False, "log_start_offset": 0, "log_end_offset": 100,
        "parse_errors": 0, "unknown_length_puts": 0, "http_errors_unexpected": 0,
        "http_503_count": 0, "total_requests": 2,
    }
    good = {
        "head_median_ms": 25.8, "pg_rtt_median_ms": 0.6,
        "bulk_16mb_payload_reconciled": True, "bulk_16mb_get_sha256_match": True,
        "bulk_16mb_put_ms": 420.0, "bulk_16mb_get_ms": 390.0,
        "s3_accounting": clean_acc, "bulk_16mb_s3_accounting": clean_acc,
    }
    validate_network_calibration_or_fail(good, "25ms", "off")

    with pytest.raises(RuntimeError, match="Calibração S3"):
        validate_network_calibration_or_fail({**good, "head_median_ms": 1.2}, "25ms", "off")
    with pytest.raises(RuntimeError, match="SHA-256"):
        validate_network_calibration_or_fail({**good, "bulk_16mb_get_sha256_match": False}, "25ms", "off")


def test_cell_manifests_non_circular_7_targets_and_100m_inlining():
    for cname, m in CELL_MANIFESTS.items():
        assert set(m["targets"]) == LITERAL_7_TARGETS, f"Célula {cname} sem os 7 alvos literais"
        assert len(m["targets"]) == 7
    p100 = get_scale("scale100m")
    assert p100.inlining_limit > p100.batch_total_rows
    # Faixas PG off vs. 5ms estritamente disjuntas
    assert PG_NETEM_BOUNDS_MS["off"][1] < PG_NETEM_BOUNDS_MS["5ms"][0]
    assert NETEM_HEAD_BOUNDS_MS["off"][1] < NETEM_HEAD_BOUNDS_MS["15ms"][0]


def test_analyze_experiments_ols_and_replicates_math():
    # y = 10 + 2*s3 + 3*pg + 0.5*s3*pg
    s3 = [0.0, 15.0, 30.0, 0.0, 15.0, 30.0]
    pg = [0.0, 0.0, 0.0, 5.0, 5.0, 5.0]
    y = [10.0 + 2.0 * a + 3.0 * b + 0.5 * a * b for a, b in zip(s3, pg)]
    fit = fit_rtt_interaction_ols(s3, pg, y)
    assert abs(fit["b0_intercept"] - 10.0) < 1e-3
    assert abs(fit["b_s3_per_ms"] - 2.0) < 1e-3
    assert abs(fit["b_pg_per_ms"] - 3.0) < 1e-3
    assert abs(fit["b_interaction"] - 0.5) < 1e-4

    rep = summarize_replicates_values([10.0, 12.0, 11.0])
    assert rep["n_replicates"] == 3 and "Exploratório" in rep["ci_note"]
    cc = compute_cycle_cost_curve(25, 100.0, 20.0, 0.5, 0.01, 2.0, 0.1)
    assert "rq_5" in cc and cc["rq_5"]["usd_per_commit"] > 0


# ---------------------------------------------------------------------------
# 2. Testes de aceite de execução v1.3 (`BENCH_RUN_ID`)
# ---------------------------------------------------------------------------

def load_run() -> tuple[dict, dict]:
    if not RUN_ID:
        pytest.skip("Defina BENCH_RUN_ID para auditar uma execução específica")
    summary_path = RESULTS / RUN_ID / "summary.json"
    assert summary_path.exists(), f"summary.json não encontrado: {summary_path}"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    oracle_path = Path("/workspace") / summary["oracle_ref"] if not Path(summary["oracle_ref"]).is_absolute() else Path(summary["oracle_ref"])
    if not oracle_path.exists():
        oracle_path = RESULTS / f"{summary['scale']}_{summary.get('batch_suffix', summary['dist'])}" / "oracle.json"
    assert oracle_path.exists(), f"oracle.json não encontrado: {oracle_path}"
    oracle = json.loads(oracle_path.read_text(encoding="utf-8"))
    return summary, oracle


def test_provenance_cell_identity_images_and_manifest_complete():
    summary, oracle = load_run()
    assert summary["contract_version"] == CONTRACT_VERSION
    assert oracle["contract_version"] == CONTRACT_VERSION
    assert summary.get("run_fingerprint") and len(summary["run_fingerprint"]) == 64
    assert summary.get("code_sha256") and len(summary["code_sha256"]) == 64
    assert summary.get("input_manifest_sha256") == oracle.get("input_manifest_sha256")

    # Valida identidade completa contra CELL_MANIFESTS quando célula oficial
    cell = summary.get("cell")
    if cell is not None:
        assert cell in CELL_MANIFESTS, f"Célula desconhecida: {cell}"
        m = CELL_MANIFESTS[cell]
        assert summary["scale"] == m["scale"]
        assert summary["dist"] == m["dist"]
        assert summary["netem"] == m["netem"]
        assert summary["pg_netem"] == m["pg_netem"]
        assert summary["init_only"] == m["init_only"]
        assert summary["seed_offset"] == m["seed_offset"]
        assert set(summary["expected_targets"]) == set(m["targets"]) == LITERAL_7_TARGETS

    profile = get_scale(summary["scale"])
    exp_cps = ["0"] if summary.get("init_only") else ([str(cp) for cp in profile.checkpoints] + ["post_compact"])
    assert summary["expected_checkpoints"] == exp_cps
    assert set(summary["targets"].keys()) == set(summary["expected_targets"])

    for tname, trec in summary["targets"].items():
        assert trec.get("run_fingerprint") == summary["run_fingerprint"]
        assert set(trec["checkpoints"].keys()) == set(exp_cps)

    prov = summary["provenance"]
    running_imgs = prov.get("running_container_images") or {}
    assert set(running_imgs.keys()) == set(EXPECTED_CONTAINERS), running_imgs
    for cname, info in running_imgs.items():
        assert str(info.get("image_id", "")).startswith("sha256:"), (cname, info)
    assert prov["duckdb"]["duckdb_version"] == "2.0.1"
    assert prov["spark"]["spark_version"].startswith("4.0.")
    assert prov["spark"]["spark_conf"].get("spark.hadoop.parquet.block.size") == str(TARGET_ROW_GROUP_BYTES)


def test_zstd_codec_and_row_group_parity_between_formats():
    summary, _ = load_run()
    init_live_sizes: dict[str, int] = {}
    init_med_rgs: dict[str, int] = {}

    for tname, trec in summary["targets"].items():
        init_live = trec["init"]["active_snapshot"]["active_live_data_bytes"]
        assert init_live > 0
        init_live_sizes[tname] = init_live

        for cp_key in ("0", "1", "post_compact"):
            if cp_key not in trec["checkpoints"]:
                continue
            pqa = trec["checkpoints"][cp_key].get("parquet_audit")
            assert pqa is not None, f"parquet_audit ausente em {tname} @ cp={cp_key}"
            assert all("ZSTD" in str(c).upper() for c in pqa["codecs"]), (tname, cp_key, pqa)
            if cp_key == "0":
                med_rg = int(pqa["median_rg_rows"])
                assert 60_000 <= med_rg <= 220_000, (tname, pqa)
                init_med_rgs[tname] = med_rg

    sizes = list(init_live_sizes.values())
    assert (max(sizes) - min(sizes)) / min(sizes) <= 0.08, init_live_sizes
    rgs = list(init_med_rgs.values())
    assert (max(rgs) / min(rgs)) <= 1.15, init_med_rgs


def test_distribution_physics_and_newest_hits():
    summary, oracle = load_run()
    num_files = oracle["num_base_files"]
    med_hits = oracle["empirical_base_files_hit_median"]
    if summary["dist"] == "uniform":
        assert med_hits >= num_files * 0.90
    else:
        assert med_hits <= max(4, num_files * 0.25)
        assert oracle["empirical_newest_quarter_share_median"] >= 0.85
        assert oracle["empirical_newest_50k_hits_median"] > 100


def test_equivalence_queries_auxiliary_signature_and_except_all():
    summary, oracle = load_run()
    oracle_cps = oracle["checkpoints_oracle"]
    final_cp_key = str(oracle["commits"])

    for tname, trec in summary["targets"].items():
        for cp_key, cp_data in trec["checkpoints"].items():
            ref_key = final_cp_key if cp_key == "post_compact" else cp_key
            expected = oracle_cps[ref_key]
            duck_cold = cp_data["duckdb_cold"]
            require_chk = cp_key in ("0", final_cp_key, "post_compact")
            if require_chk or duck_cold.get("checksum") is not None:
                assert duck_cold["checksum"] == expected["checksum"]
            if (not summary.get("init_only")) and cp_key in (final_cp_key, "post_compact") and summary["scale"] != "scale100m":
                ea = duck_cold.get("except_all")
                assert ea is not None and ea["exact_match"] is True, (tname, cp_key, ea)

            for qname, exp_rows in expected["queries"].items():
                assert duck_cold["queries"][qname]["result_rows"] == exp_rows
                assert cp_data["duckdb_warm_nocache"]["queries"][qname]["result_rows"] == exp_rows
                assert cp_data["duckdb_warm_cached"]["queries"][qname]["result_rows"] == exp_rows

            if "spark_read" in cp_data:
                sr = cp_data["spark_read"]
                if "checksum" in sr:
                    assert sr["checksum"] == expected["checksum"]
                for qname, exp_rows in expected["queries"].items():
                    assert sr["queries"][qname]["result_rows"] == exp_rows


def test_mor_mechanisms_dv_reconciliation_and_positive_negative_inlining():
    summary, _ = load_run()
    if summary.get("init_only"):
        pytest.skip("Célula init_only (sem merges/compactação)")
    profile = get_scale(summary["scale"])
    targets = summary["targets"]

    mor_targets = ("delta_dv", "iceberg_v2_mor", "iceberg_v3_dv", "iceberg_v3_s3a", "ducklake_puffin")
    for tname in mor_targets:
        trec = targets[tname]
        for seg in trec["merge_segments"]:
            act = seg["active_snapshot"]
            inv = seg["s3_inventory"]["by_ext"]
            phys_b = act["active_delete_physical_bytes"]

            if tname in ("iceberg_v3_dv", "iceberg_v3_s3a"):
                assert act["invalid_v3_descriptors"] == 0, act
                assert act["overlapping_v3_blobs"] == 0, act
                assert act["s3_physical_reconciliation_mismatches"] == 0, act
                assert 0 <= act["active_delete_blob_bytes"] <= phys_b <= inv.get(".puffin", {}).get("bytes", 0)
            elif tname == "iceberg_v2_mor":
                assert act["s3_physical_reconciliation_mismatches"] == 0, act
                assert act["active_delete_blob_bytes"] == phys_b
            elif tname == "delta_dv":
                assert act["unresolved_delete_files"] == 0, act
                assert 0 <= act["active_delete_external_blob_bytes"] <= phys_b <= inv.get(".bin", {}).get("bytes", 0)
            elif tname == "ducklake_puffin":
                # DuckLake não finge ter tamanho de blob lógico individual
                assert act["active_delete_blob_bytes"] is None
                assert act["active_delete_blob_bytes_available"] is False
                assert 0 <= phys_b <= inv.get(".puffin", {}).get("bytes", 0)

        pre_active = trec["merge_segments"][-1]["active_snapshot"]
        assert pre_active["active_delete_vectors"] > 0
        comp = trec["compaction"]
        assert comp["active_delete_vectors_before"] > 0
        assert comp["active_delete_vectors_after"] == 0

    assert targets["delta_cow"]["merge_segments"][-1]["active_snapshot"]["active_delete_vectors"] == 0

    # Controle NEGATIVO (ducklake_puffin, inlining=0): ZERO linhas e ZERO bytes de tabelas de dados inlined!
    puffin_pg = targets["ducklake_puffin"]["merge_segments"][-1]["batches"][-1]["pg_accounting"]
    assert puffin_pg["inlined_data_rows_active_after"] == 0, puffin_pg
    assert puffin_pg["inlined_data_table_bytes_after"] == 0, puffin_pg

    # Controle POSITIVO (ducklake_inline, inlining_limit > 0): linhas vivas > 0 pré-compactação e == 0 pós-flush!
    if profile.inlining_limit > 0:
        inline_pre_pg = targets["ducklake_inline"]["merge_segments"][-1]["batches"][-1]["pg_accounting"]
        assert inline_pre_pg["inlined_data_rows_active_after"] > 0, inline_pre_pg
        assert inline_pre_pg["inlined_data_table_bytes_after"] > 0, inline_pre_pg
        inline_post_pg = targets["ducklake_inline"]["compaction"]["pg_accounting"]
        assert inline_post_pg["inlined_data_rows_active_after"] == 0, inline_post_pg


def test_network_calibrations_and_100pct_s3_windows_present_and_clean():
    summary, _ = load_run()
    profile = get_scale(summary["scale"])

    # Valida calibração inicial E todas as calibrações de sessões --resume
    validate_network_calibration_or_fail(summary["network_calibration"], summary["netem"], summary["pg_netem"])
    for rcalib in summary.get("resume_calibrations", []):
        validate_network_calibration_or_fail(rcalib, summary["netem"], summary["pg_netem"])

    def assert_clean(label: str, acc: dict, require_nonempty: bool = False):
        assert isinstance(acc, dict), (label, acc)
        assert acc.get("log_missing") is False, (label, acc)
        assert acc["log_end_offset"] >= acc["log_start_offset"], (label, acc)
        assert acc["parse_errors"] == 0, (label, acc)
        assert acc["unknown_length_puts"] == 0, (label, acc)
        assert acc["http_errors_unexpected"] == 0, (label, acc)
        assert acc["http_503_count"] == 0, (label, acc)
        assert acc["head_404_data_files"] == 0, (label, acc)
        if require_nonempty:
            assert acc["total_requests"] > 0 and acc["log_end_offset"] > acc["log_start_offset"], (label, acc)

    for tname, trec in summary["targets"].items():
        assert_clean(f"{tname}.init", trec["init"]["s3_accounting"], require_nonempty=True)

        if not summary.get("init_only"):
            for seg in trec["merge_segments"]:
                for b in seg["batches"]:
                    must_hit_s3 = tname != "ducklake_inline"
                    assert_clean(f"{tname}.batch_{b['batch']}", b["s3_accounting"], require_nonempty=must_hit_s3)
                    if tname.startswith("ducklake_"):
                        assert "cdc_load_s" in b and "dml_tx_s" in b
                    if tname == "delta_cow" and profile.cow_vacuum_interval > 0 and (b["batch"] % profile.cow_vacuum_interval == 0):
                        assert b.get("cow_vacuumed") is True and b.get("cow_vacuum_s3") is not None
                        assert_clean(f"{tname}.batch_{b['batch']}.vacuum", b["cow_vacuum_s3"], require_nonempty=True)
            assert_clean(f"{tname}.compact", trec["compaction"]["s3_accounting"], require_nonempty=(tname != "delta_cow"))

        for cp_key, cp_data in trec["checkpoints"].items():
            cold = cp_data["duckdb_cold"]
            assert set(cold["attach_s3_by_query"].keys()) == {"q1_point_lookup", "q2_recent_range_agg", "q3_full_scan_agg"}
            for qname, as3 in cold["attach_s3_by_query"].items():
                assert_clean(f"{tname}.cp{cp_key}.cold.{qname}.attach", as3)
            for qname, qd in cold["queries"].items():
                assert_clean(f"{tname}.cp{cp_key}.cold.{qname}", qd["cold_s3"], require_nonempty=(tname != "ducklake_inline" or qname != "q1_point_lookup"))

            for warm_key in ("duckdb_warm_nocache", "duckdb_warm_cached"):
                assert_clean(f"{tname}.cp{cp_key}.{warm_key}.attach", cp_data[warm_key]["attach_s3"])
                for qname, qd in cp_data[warm_key]["queries"].items():
                    reps = qd["warm_s3_reps"]  # obrigatório, sem fallback!
                    assert len(reps) == profile.read_reps, (tname, cp_key, warm_key, qname)
                    for r_i, racc in enumerate(reps):
                        assert_clean(f"{tname}.cp{cp_key}.{warm_key}.{qname}.rep{r_i}", racc)

            if "delta_reader_mode_comparison" in cp_data:
                for dm, drec in cp_data["delta_reader_mode_comparison"].items():
                    assert_clean(f"{tname}.cp{cp_key}.dm.{dm}.attach", drec["attach_s3"])
                    for qname, qd in drec["queries"].items():
                        assert len(qd["warm_s3_reps"]) == profile.read_reps
                        for r_i, racc in enumerate(qd["warm_s3_reps"]):
                            assert_clean(f"{tname}.cp{cp_key}.dm.{dm}.{qname}.rep{r_i}", racc)

            if "spark_read" in cp_data:
                for qname, qd in cp_data["spark_read"]["queries"].items():
                    assert_clean(f"{tname}.cp{cp_key}.spark.cold.{qname}", qd["cold_s3"])
                    assert len(qd["warm_s3_reps"]) == profile.read_reps
                    for r_i, racc in enumerate(qd["warm_s3_reps"]):
                        assert_clean(f"{tname}.cp{cp_key}.spark.warm.{qname}.rep{r_i}", racc)


# ---------------------------------------------------------------------------
# 3. Aceite da Célula 0 (`BENCH_SWEEP_PATH`) e coerência cruzada (`BENCH_VERIFY_GATE_SET=1`)
# ---------------------------------------------------------------------------

def test_occupancy_sweep_v13_acceptance():
    if not SWEEP_PATH:
        pytest.skip("Defina BENCH_SWEEP_PATH para auditar occupancy_sweep_32m_v13.json")
    p = Path(SWEEP_PATH)
    assert p.exists(), f"Sweep ausente: {p}"
    d = json.loads(p.read_text(encoding="utf-8"))
    assert d["contract_version"] == CONTRACT_VERSION
    assert d.get("code_sha256") and len(d["code_sha256"]) == 64
    assert d.get("base_manifest_sha256") and len(d["base_manifest_sha256"]) == 64
    assert d["base_rows"] == 32_000_000 and d["base_files"] == 64

    bounds = d["real_file_bounds"]
    assert len(bounds) == 64
    assert sum(b["rows"] for b in bounds) == 32_000_000
    validate_file_bounds([(b["lo"], b["hi"]) for b in bounds], 32_000_000)

    pts = d["points"]
    assert len(pts) == 11
    for pt in pts:
        assert pt["rows_updated"] == pt["rows_requested"], pt
        assert pt["files_rewritten"] == pt["deterministic_files_hit_on_real_bounds"], (
            f"Divergência determinística em {pt['dist']} p={pt['p']}: "
            f"rewritten={pt['files_rewritten']} != det={pt['deterministic_files_hit_on_real_bounds']}"
        )
        acc = pt["s3_accounting"]
        assert acc["log_missing"] is False and acc["parse_errors"] == 0
        assert acc["unknown_length_puts"] == 0 and acc["http_errors_unexpected"] == 0
        assert acc["http_503_count"] == 0 and acc["total_requests"] > 0 and acc["put_payload_bytes"] > 0
        if pt["dist"] == "lomax_recency" and pt["p"] >= 2e-3:
            assert pt["newest_50k_hits"] > 10_000, pt


def test_cross_gate_code_and_images_coherence():
    if not VERIFY_GATE_SET:
        pytest.skip("Defina BENCH_VERIFY_GATE_SET=1 para validar coerência cruzada dos 3 gates v1.3")
    u = json.loads((RESULTS / "v13_dryrun_uniform_0ms" / "summary.json").read_text(encoding="utf-8"))
    l = json.loads((RESULTS / "v13_dryrun_lomax_25ms" / "summary.json").read_text(encoding="utf-8"))
    s = json.loads((RESULTS / "occupancy_sweep_32m_v13.json").read_text(encoding="utf-8"))

    assert u["code_sha256"] == l["code_sha256"] == s["code_sha256"]
    u_imgs = u["provenance"]["running_container_images"]
    l_imgs = l["provenance"]["running_container_images"]
    assert u_imgs == l_imgs
    if s.get("running_container_images") is not None:
        assert s["running_container_images"] == u_imgs
