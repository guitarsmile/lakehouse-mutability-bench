"""Utilitários puros (sem dependência de PySpark) para decodificação e validação de Deletion Vectors.

Permite testar unitariamente no host, sem JVM, o decodificador Z85 oficial do Delta Protocol
e a validação de descritores Puffin do Apache Iceberg v2/v3.
"""

from __future__ import annotations

import uuid
from typing import Any

# Alfabeto Z85 oficial (ZeroMQ RFC 32), adotado pelo Delta Lake Protocol para Deletion Vectors
Z85_ALPHABET = (
    "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"
)
_Z85_MAP = {ch: idx for idx, ch in enumerate(Z85_ALPHABET)}


def delta_dv_rel_path(storage_type: str, path_or_inline: str) -> str | None:
    """Decodifica `pathOrInlineDv` (Delta Protocol) para o caminho do arquivo `.bin`.

    - `storage_type == 'i'`: inline no JSON do `_delta_log` (retorna None).
    - `storage_type == 'p'`: caminho absoluto já resolvido.
    - `storage_type == 'u'`: `[randomPrefix] + 20 chars Z85` -> `[randomPrefix/]deletion_vector_<uuid>.bin`.
    """
    if storage_type == "i" or not path_or_inline:
        return None
    if storage_type == "p":
        return path_or_inline
    if storage_type == "u":
        if len(path_or_inline) < 20:
            raise ValueError(f"pathOrInlineDv inválido para storageType='u': {path_or_inline!r}")
        prefix = path_or_inline[:-20]
        encoded_uuid = path_or_inline[-20:]
        raw = bytearray()
        for i in range(0, 20, 5):
            val = 0
            for ch in encoded_uuid[i : i + 5]:
                if ch not in _Z85_MAP:
                    raise ValueError(f"Caractere fora do alfabeto Z85: {ch!r}")
                val = val * 85 + _Z85_MAP[ch]
            if val > 0xFFFFFFFF:
                raise ValueError(f"Overflow Z85 no bloco {encoded_uuid[i:i+5]!r}")
            raw.extend(val.to_bytes(4, "big"))
        dv_uuid = uuid.UUID(bytes=bytes(raw))
        fname = f"deletion_vector_{dv_uuid}.bin"
        return f"{prefix}/{fname}" if prefix else fname
    raise ValueError(f"storageType Delta desconhecido: {storage_type!r}")


def summarize_iceberg_delete_descriptors(
    rows: list[dict[str, Any]],
    format_version: int,
    s3_key_sizes: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Agrega e valida descritores de `.delete_files` (Iceberg v2 ou v3) sem dupla contagem.

    Em format_version == 3 (Puffin Deletion Vectors):
    - `content_offset` e `content_size_in_bytes` são OBRIGATÓRIOS (`offset >= 0`, `size > 0`,
      `offset + size <= file_size_in_bytes`), sem fallback silencioso para `file_size_in_bytes`.
    Em format_version == 2 (position delete Parquet):
    - cada entrada é um arquivo inteiro (`blob_bytes == file_size_in_bytes`).
    """
    vectors = len(rows)
    deleted_rows = 0
    blob_bytes = 0
    invalid_v3_descriptors = 0
    inconsistent_file_sizes = 0
    phys_by_path: dict[str, int] = {}
    ranges_by_path: dict[str, list[tuple[int, int]]] = {}
    sample: list[dict[str, Any]] = []

    for r in rows:
        fp = str(r["file_path"]).replace("s3a://", "s3://")
        fsz = int(r["file_size_in_bytes"] or 0)
        recs = int(r.get("record_count") or 0)
        off = r.get("content_offset")
        csz = r.get("content_size_in_bytes")
        deleted_rows += recs

        if fp in phys_by_path:
            if phys_by_path[fp] != fsz:
                inconsistent_file_sizes += 1
        else:
            phys_by_path[fp] = fsz

        if format_version >= 3:
            if off is None or csz is None:
                invalid_v3_descriptors += 1
            else:
                off_i = int(off)
                csz_i = int(csz)
                if off_i < 0 or csz_i <= 0 or (off_i + csz_i) > fsz:
                    invalid_v3_descriptors += 1
                else:
                    blob_bytes += csz_i
                    ranges_by_path.setdefault(fp, []).append((off_i, off_i + csz_i))
        else:
            blob_bytes += fsz

        if len(sample) < 5:
            sample.append(
                {
                    "file_path": fp,
                    "content_offset": int(off) if off is not None else None,
                    "content_size_in_bytes": int(csz) if csz is not None else None,
                    "file_size_in_bytes": fsz,
                    "record_count": recs,
                }
            )

    # Verifica sobreposição de faixas (offset, offset+size) dentro de um mesmo arquivo Puffin
    overlapping_v3_blobs = 0
    for ranges in ranges_by_path.values():
        ordered = sorted(ranges)
        for idx in range(1, len(ordered)):
            if ordered[idx][0] < ordered[idx - 1][1]:
                overlapping_v3_blobs += 1

    # Reconcilia tamanho físico reportado por cada chave contra o inventário S3 real (quando fornecido)
    s3_mismatches = 0
    if s3_key_sizes is not None:
        for fp, fsz in phys_by_path.items():
            # Extrai key relativa de s3://bucket/key
            _, _, rest = fp.partition("://")
            _, _, key = rest.partition("/")
            actual = s3_key_sizes.get(key)
            if actual is None or actual != fsz:
                s3_mismatches += 1

    return {
        "active_delete_vectors": vectors,
        "active_delete_files": vectors,
        "active_deleted_rows": deleted_rows,
        "active_delete_blob_bytes": blob_bytes,
        "active_delete_blob_bytes_available": True,
        "active_delete_physical_files": len(phys_by_path),
        "active_delete_physical_bytes": sum(phys_by_path.values()),
        "invalid_v3_descriptors": invalid_v3_descriptors,
        "overlapping_v3_blobs": overlapping_v3_blobs,
        "inconsistent_file_sizes": inconsistent_file_sizes,
        "s3_physical_reconciliation_mismatches": s3_mismatches if s3_key_sizes is not None else None,
        "delete_vector_sample": sample,
    }
