"""Proveniência determinística (Contrato Experimental v1.3).

Vincula cada célula e alvo ao código-fonte, configuração efetiva, manifesto SHA-256
de conteúdo dos Parquets de entrada e IDs exatos das 5 imagens dos containers em execução.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from typing import Any

TRACKED_GLOBS = (
    "compose.yaml",
    "Makefile",
    "docker/*",
    "proxy/*",
    "bench/*.py",
    "tests/*.py",
)

EXPECTED_CONTAINERS = (
    "bench-rustfs",
    "bench-s3-proxy",
    "bench-postgres",
    "bench-spark",
    "bench-duckdb",
)


def compute_code_fingerprint(root: Path) -> dict[str, Any]:
    """Calcula SHA-256 determinístico de todos os arquivos-fonte e infra do benchmark."""
    files: list[Path] = []
    for pattern in TRACKED_GLOBS:
        files.extend(p for p in root.glob(pattern) if p.is_file())
    unique_sorted = sorted({p.resolve() for p in files})

    hasher = hashlib.sha256()
    per_file: dict[str, str] = {}
    for path in unique_sorted:
        rel = str(path.relative_to(root.resolve()))
        data = path.read_bytes()
        fsha = hashlib.sha256(data).hexdigest()
        per_file[rel] = fsha
        hasher.update(rel.encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(fsha.encode("ascii"))
        hasher.update(b"\n")

    return {
        "code_sha256": hasher.hexdigest(),
        "file_count": len(per_file),
        "files_sha256": per_file,
    }


def inspect_running_container_images() -> dict[str, dict[str, Any]]:
    """Inspeciona exatamente os 5 containers ativos da stack (ID real da imagem + RepoDigests)."""
    out: dict[str, dict[str, Any]] = {}
    for cname in EXPECTED_CONTAINERS:
        proc = subprocess.run(
            ["docker", "inspect", cname],
            text=True,
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Container obrigatório '{cname}' não está acessível: {proc.stderr.strip()}")
        info = json.loads(proc.stdout)[0]
        img_id = str(info.get("Image", ""))
        cfg_img = str(info.get("Config", {}).get("Image", ""))
        img_proc = subprocess.run(
            ["docker", "image", "inspect", img_id, "--format", "{{json .RepoDigests}}"],
            text=True,
            capture_output=True,
            check=False,
        )
        repo_digests = json.loads(img_proc.stdout) if img_proc.returncode == 0 and img_proc.stdout.strip() else []
        out[cname] = {
            "config_image": cfg_img,
            "image_id": img_id,
            "repo_digests": sorted(str(d) for d in (repo_digests or [])),
        }
    return out


def hash_running_container_images(images_map: dict[str, dict[str, Any]]) -> str:
    raw = json.dumps(images_map, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_run_fingerprint(
    code_sha256: str,
    contract_version: str,
    cell: str | None,
    scale: str,
    dist: str,
    netem: str,
    pg_netem: str,
    delta_mode: str,
    spark_reads_all: bool,
    init_only: bool,
    expected_targets: list[str] | tuple[str, ...],
    seed: int,
    seed_offset: int,
    target_rg_bytes: int,
    running_images_sha256: str,
    oracle_summary: dict[str, Any],
) -> str:
    """Vincula código + ambiente efetivo + identidade da célula + SHA-256 do conteúdo dos inputs."""
    payload = {
        "contract_version": contract_version,
        "code_sha256": code_sha256,
        "running_images_sha256": running_images_sha256,
        "cell": cell,
        "scale": scale,
        "dist": dist,
        "netem": netem,
        "pg_netem": pg_netem,
        "delta_mode": delta_mode,
        "spark_reads_all": bool(spark_reads_all),
        "init_only": bool(init_only),
        "expected_targets": list(expected_targets),
        "seed": seed,
        "seed_offset": seed_offset,
        "target_row_group_bytes": target_rg_bytes,
        "oracle_contract_version": oracle_summary.get("contract_version"),
        "base_manifest_sha256": oracle_summary.get("base_manifest_sha256"),
        "input_manifest_sha256": oracle_summary.get("input_manifest_sha256"),
        "num_base_files": oracle_summary.get("num_base_files"),
        "commits": oracle_summary.get("commits"),
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def verify_resume_compatibility(existing_summary: dict[str, Any], current_run_fp: str) -> None:
    """Recusa --resume se código, imagens em execução, célula, parâmetros ou conteúdo dos inputs mudaram."""
    old_fp = existing_summary.get("run_fingerprint")
    if not old_fp or old_fp != current_run_fp:
        raise RuntimeError(
            "Retomada (--resume) recusada por incompatibilidade de proveniência: "
            f"summary.json tem run_fingerprint={old_fp!r}, execução atual exige {current_run_fp!r}. "
            "Use um novo --run-id ou limpe o diretório antigo antes de reexecutar."
        )
    for tname, trec in existing_summary.get("targets", {}).items():
        tfp = trec.get("run_fingerprint")
        if tfp != current_run_fp:
            raise RuntimeError(
                f"Retomada (--resume) recusada: alvo '{tname}' gravado com "
                f"run_fingerprint={tfp!r} != {current_run_fp!r}."
            )
