"""Gate 6: Validação determinística dos 6 Gates da Fase 0 e equivalência semântica 128-bit."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

RESULTS = Path("/results")


def load_json(name: str) -> dict:
    path = RESULTS / name
    assert path.exists(), f"Artefato ausente: {path}"
    return json.loads(path.read_text(encoding="utf-8"))


def test_gate1_network_latency_and_accounting():
    base = load_json("spike_gate1_baseline.json")
    netem = load_json("spike_gate1_netem_25ms.json")

    # Sem netem, HEAD/GET local deve ficar bem abaixo de 10 ms
    assert base["head_median_ms"] < 10.0, base
    assert base["get_median_ms"] < 10.0, base

    # Com netem 25ms FIFO, mediana deve subir pelo menos +18 ms (e ficar numa janela realista 18..45 ms)
    delta_head = netem["head_median_ms"] - base["head_median_ms"]
    delta_get = netem["get_median_ms"] - base["get_median_ms"]
    assert 18.0 <= delta_head <= 45.0, f"delta_head={delta_head}ms"
    assert 18.0 <= delta_get <= 45.0, f"delta_get={delta_get}ms"

    # Contabilização HTTP deve capturar todas as classes sem erros
    for report in (base, netem):
        acc = report["s3_accounting"]
        assert acc["http_errors_unexpected"] == 0, acc
        assert acc["counts"]["HEAD"] >= 30, acc
        assert acc["counts"]["GET"] >= 30, acc
        assert acc["counts"]["PUT_OBJECT"] >= 5, acc
        assert acc["counts"]["LIST"] >= 5, acc


def test_gate2_delta_cow_vs_dv_physical_artifacts():
    spark = load_json("spike_spark.json")
    cow = spark["targets"]["delta_cow"]
    dv = spark["targets"]["delta_dv"]

    # Delta CoW não gera arquivos .bin de Deletion Vector; Delta DV precisa gerar
    assert ".bin" not in cow["after_s3"]["by_ext"], cow["after_s3"]
    assert dv["after_s3"]["by_ext"].get(".bin", {}).get("count", 0) >= 1, dv["after_s3"]

    # Amplificação física de escrita: Delta DV deve gravar muito menos bytes no S3 que Delta CoW
    cow_write_bytes = sum(b["s3_accounting"]["put_payload_bytes"] for b in cow["batches"])
    dv_write_bytes = sum(b["s3_accounting"]["put_payload_bytes"] for b in dv["batches"])
    assert dv_write_bytes < cow_write_bytes * 0.5, (
        f"Esperado DV ({dv_write_bytes}) << CoW ({cow_write_bytes})"
    )


def test_gate3_iceberg_v2_vs_v3_physical_artifacts():
    spark = load_json("spike_spark.json")
    v2 = spark["targets"]["iceberg_v2_mor"]
    v3 = spark["targets"]["iceberg_v3_dv"]

    # Iceberg v2 usa position delete em Parquet (sem .puffin); v3 usa Puffin DVs (.puffin)
    assert ".puffin" not in v2["after_s3"]["by_ext"], v2["after_s3"]
    assert v3["after_s3"]["by_ext"].get(".puffin", {}).get("count", 0) >= 1, v3["after_s3"]


def test_gate4_ducklake_puffin_vs_inlining():
    dl = load_json("spike_ducklake.json")["gate4_ducklake"]
    puffin_prof = dl["ducklake_puffin_no_inline"]
    inline_prof = dl["ducklake_default_inline"]

    # Com DATA_INLINING_ROW_LIMIT=0 e WRITE_DELETION_VECTORS=true, precisa gravar .puffin no S3
    assert puffin_prof["after_s3"]["by_ext"].get(".puffin", {}).get("count", 0) >= 1, (
        puffin_prof["after_s3"]
    )
    # Com inlining ativo (10k), lotes de 5k linhas devem disparar muito menos PUTs no S3
    puffin_puts = sum(b["s3_accounting"]["counts"].get("PUT_OBJECT", 0) for b in puffin_prof["batches"])
    inline_puts = sum(b["s3_accounting"]["counts"].get("PUT_OBJECT", 0) for b in inline_prof["batches"])
    assert inline_puts < puffin_puts, f"inline_puts={inline_puts} vs puffin_puts={puffin_puts}"


def test_gate6_semantic_equivalence_128bit_checksum():
    oracle = load_json("spike_oracle.json")["oracle_checksum"]
    spark = load_json("spike_spark.json")["targets"]
    dl = load_json("spike_ducklake.json")

    # 1. Todos os 4 alvos Spark devem bater 100% com o oráculo independente
    for name in ("delta_cow", "delta_dv", "iceberg_v2_mor", "iceberg_v3_dv"):
        assert spark[name]["checksum"] == oracle, f"Divergência semântica em Spark/{name}"

    # 2. Ambos os perfis DuckLake devem bater 100% com o oráculo independente
    for name in ("ducklake_puffin_no_inline", "ducklake_default_inline"):
        assert dl["gate4_ducklake"][name]["checksum"] == oracle, f"Divergência semântica em DuckLake/{name}"

    # 3. TODA leitura cruzada do Gate 5 PRECISA retornar status == 'ok' e bater 100% com o oráculo
    cross = dl["gate5_cross_reads"]
    for name, res in cross.items():
        assert res["status"] == "ok", f"Leitura cruzada falhou em DuckDB/{name}: {res}"
        assert res["checksum"] == oracle, f"Leitura cruzada silenciosamente errada em DuckDB/{name}!"
