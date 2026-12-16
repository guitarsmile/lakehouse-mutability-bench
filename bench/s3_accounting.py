"""Contabilização exata de requisições HTTP S3 via log JSONL do s3-proxy (Contrato v1.3).

Melhorias v1.3 (pós-3ª curadoria independente):
- Classificação S3 estrita:
  - `GET /bucket/key?uploadId=...` -> `LIST` (ListParts, $0,005/1k);
  - `GET /bucket?location|versioning|acl|policy` -> `GET_BUCKET_META` (não infla LIST);
  - `POST ?delete` -> `DELETE_BATCH` ($0,00);
  - `POST ?uploads` / `POST ?uploadId=` -> `MULTIPART_CTRL` ($0,005/1k);
  - `POST` desconhecido -> `POST_OTHER` (nunca cai em `PUT_OBJECT`).
- Rejeita valores malformados em `decoded_len` / `content_length` / `req_bytes` (incrementa `parse_errors`,
  sem fallback silencioso nem falsos zeros).
- Não perdoa `HEAD 404` em arquivos de dados (`.parquet`, `.bin`, `.puffin`); contabiliza `head_404_data_files`
  como erro inesperado e mantém `head_404_probe_count` para probes de diretório/metadados.
- `put_payload_bytes` e `put_bytes_by_ext` somam estritamente `PUT_OBJECT` bem-sucedidos (`status < 400`);
  PUTs falhados vão para `failed_put_bytes`, e respostas `5xx` não entram na tarifa estimada AWS S3.
- `delete_s3_prefix_checked()` verifica `resp.get("Errors")` em `DeleteObjects`.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import numpy as np

# Preços públicos de referência AWS S3 Standard (us-east-1) por 1.000 requisições
AWS_S3_USD_PER_1K_WRITE_LIST = 0.005   # PUT, COPY, POST (exceto DeleteObjects), LIST
AWS_S3_USD_PER_1K_READ = 0.0004        # GET, HEAD, SELECT

_BUCKET_META_PARAMS = frozenset({"location", "versioning", "acl", "policy", "encryption", "tagging", "lifecycle"})
_DATA_FILE_EXTS = frozenset({".parquet", ".bin", ".puffin"})


def get_s3_client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def delete_s3_prefix_checked(bucket: str, prefix: str) -> int:
    """Apaga objetos sob prefixo conferindo erros parciais retornados em HTTP 200 por DeleteObjects."""
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    batch: list[dict[str, str]] = []
    deleted = 0

    def _flush(items: list[dict[str, str]]) -> int:
        resp = s3.delete_objects(Bucket=bucket, Delete={"Objects": items, "Quiet": False})
        errs = resp.get("Errors") or []
        if errs:
            raise RuntimeError(f"DeleteObjects retornou erros parciais sob s3://{bucket}/{prefix}: {errs[:5]}")
        return len(resp.get("Deleted") or items)

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            batch.append({"Key": obj["Key"]})
            if len(batch) == 1000:
                deleted += _flush(batch)
                batch.clear()
    if batch:
        deleted += _flush(batch)
    return deleted


def classify_s3_request(method: str, uri: str, copy_source: str = "") -> str:
    """Classifica cada requisição HTTP S3 em classes mutuamente exclusivas."""
    m = method.upper()
    parts = urlsplit(uri)
    clean_path = parts.path.strip("/")
    qs = parse_qs(parts.query, keep_blank_values=True)

    if m == "GET":
        if "uploadId" in qs:
            return "LIST"  # ListParts (API S3, classe LIST)
        if "/" not in clean_path:
            if any(k in qs for k in _BUCKET_META_PARAMS):
                return "GET_BUCKET_META"
            return "LIST"
        if "list-type" in qs or "prefix" in qs or "delimiter" in qs or "uploads" in qs:
            return "LIST"
        return "GET"

    if m == "PUT":
        if copy_source and copy_source != "-":
            return "COPY_OBJECT"
        return "PUT_OBJECT"

    if m == "POST":
        if "delete" in qs:
            return "DELETE_BATCH"
        if "uploads" in qs or "uploadId" in qs:
            return "MULTIPART_CTRL"
        return "POST_OTHER"

    if m == "HEAD":
        return "HEAD"

    if m == "DELETE":
        return "DELETE"

    return "OTHER"


def _parse_int_strict(val: Any) -> tuple[int | None, bool]:
    """Retorna (valor_ou_None, malformado).

    `None`, `""` e `"-"` significam ausente (não malformado).
    Qualquer string não numérica (ex.: "invalid") ou negativa retorna (None, True).
    """
    if val is None:
        return None, False
    s = str(val).strip()
    if not s or s == "-":
        return None, False
    try:
        iv = int(s)
        if iv < 0:
            return None, True
        return iv, False
    except ValueError:
        return None, True


def _uri_ext_bucket(uri: str) -> str:
    path = urlsplit(uri).path
    suf = Path(path).suffix.lower()
    if suf in (".parquet", ".bin", ".puffin", ".json", ".avro"):
        return suf
    return "other"


def parse_s3_jsonl_text(
    raw: str,
    start_offset: int = 0,
    end_offset: int = 0,
    log_missing: bool = False,
    capture_put_uris: bool = False,
) -> dict[str, Any]:
    """Parser puro e testável com fixtures sobre um recorte de linhas JSONL do s3-proxy."""
    counts = {
        "PUT_OBJECT": 0,
        "COPY_OBJECT": 0,
        "MULTIPART_CTRL": 0,
        "DELETE_BATCH": 0,
        "POST_OTHER": 0,
        "LIST": 0,
        "GET": 0,
        "GET_BUCKET_META": 0,
        "HEAD": 0,
        "DELETE": 0,
        "OTHER": 0,
    }
    put_bytes_by_ext = {".parquet": 0, ".bin": 0, ".puffin": 0, ".json": 0, ".avro": 0, "other": 0}
    http_errors_unexpected = 0
    http_503_count = 0
    head_404_probe_count = 0
    head_404_pre_put_probe_count = 0
    head_404_data_files = 0
    parse_errors = 0
    unknown_length_puts = 0
    aws_chunked_puts = 0
    req_wire_bytes = 0
    put_payload_bytes = 0
    failed_put_bytes = 0
    post_ctrl_bytes = 0
    resp_bytes = 0
    body_bytes = 0
    get_body_bytes = 0
    billable_write_list = 0
    billable_read = 0
    durations_ms: list[float] = []
    put_uris: list[str] = []

    parsed_recs: list[dict[str, Any]] = []
    put_ok_paths: set[str] = set()
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            parse_errors += 1
            continue
        if not isinstance(rec, dict) or "method" not in rec or "status" not in rec or "uri" not in rec:
            parse_errors += 1
            continue
        uri = str(rec.get("uri") or "").strip()
        if not uri:
            parse_errors += 1
            continue
        if uri.startswith("/proxy-health") or uri.startswith("/health"):
            continue
        parsed_recs.append(rec)
        try:
            st0 = int(rec["status"])
        except (TypeError, ValueError):
            continue
        m0 = str(rec.get("method", "")).upper()
        k0 = classify_s3_request(m0, uri, copy_source=str(rec.get("copy_source", "") or ""))
        if k0 in ("PUT_OBJECT", "MULTIPART_CTRL", "COPY_OBJECT") and st0 < 400:
            put_ok_paths.add(urlsplit(uri).path)

    for rec in parsed_recs:
        uri = str(rec.get("uri") or "").strip()

        method = str(rec.get("method", "")).upper()
        copy_src = str(rec.get("copy_source", "") or "")
        kind = classify_s3_request(method, uri, copy_source=copy_src)
        counts[kind] = counts.get(kind, 0) + 1

        try:
            status = int(rec["status"])
        except (TypeError, ValueError):
            parse_errors += 1
            continue

        if status == 503:
            http_503_count += 1

        uri_path = urlsplit(uri).path
        uri_suffix = Path(uri_path).suffix.lower()
        is_data_ext = uri_suffix in _DATA_FILE_EXTS

        is_expected_404 = False
        if status == 404 and kind == "HEAD":
            if is_data_ext:
                if uri_path in put_ok_paths:
                    head_404_pre_put_probe_count += 1
                    is_expected_404 = True
                else:
                    head_404_data_files += 1
            else:
                head_404_probe_count += 1
                is_expected_404 = True
        elif status == 404 and method == "GET" and "_delta_log/_last_checkpoint" in uri:
            is_expected_404 = True

        if status >= 400 and not is_expected_404:
            http_errors_unexpected += 1

        req_len, req_bad = _parse_int_strict(rec.get("req_bytes"))
        if req_bad or req_len is None:
            parse_errors += 1
            req_len = 0
        req_wire_bytes += req_len

        dec, dec_bad = _parse_int_strict(rec.get("decoded_len"))
        cl, cl_bad = _parse_int_strict(rec.get("content_length"))
        if dec_bad or cl_bad:
            parse_errors += 1
        resolved_len = dec if dec is not None else cl

        ce = str(rec.get("content_encoding") or "").lower()
        if kind == "PUT_OBJECT" and "aws-chunked" in ce:
            aws_chunked_puts += 1
            # Com aws-chunked, content_length inclui framing; só decoded_len é exato!
            if dec is None:
                resolved_len = None

        if kind == "PUT_OBJECT":
            if resolved_len is None:
                unknown_length_puts += 1
            elif status < 400:
                put_payload_bytes += resolved_len
                put_bytes_by_ext[_uri_ext_bucket(uri)] += resolved_len
                if capture_put_uris:
                    put_uris.append(uri_path)
            else:
                failed_put_bytes += resolved_len
        elif kind in ("MULTIPART_CTRL", "DELETE_BATCH", "POST_OTHER"):
            if resolved_len is not None and status < 400:
                post_ctrl_bytes += resolved_len

        rb, rb_bad = _parse_int_strict(rec.get("resp_bytes"))
        bb, bb_bad = _parse_int_strict(rec.get("body_bytes"))
        if rb_bad or bb_bad or rb is None or bb is None:
            parse_errors += 1
        resp_bytes += rb or 0
        body_bytes += bb or 0
        if kind == "GET" and status < 400:
            get_body_bytes += bb or 0

        try:
            durations_ms.append(float(rec.get("duration_s", 0.0)) * 1000.0)
        except (TypeError, ValueError):
            parse_errors += 1

        # Tarifa AWS S3: erros 5xx não são cobrados
        if status < 500:
            if kind in ("PUT_OBJECT", "COPY_OBJECT", "MULTIPART_CTRL", "POST_OTHER", "LIST"):
                billable_write_list += 1
            elif kind in ("GET", "GET_BUCKET_META", "HEAD"):
                billable_read += 1

    total_reqs = sum(counts.values())
    est_usd = (
        (billable_write_list / 1000.0) * AWS_S3_USD_PER_1K_WRITE_LIST
        + (billable_read / 1000.0) * AWS_S3_USD_PER_1K_READ
    )
    out: dict[str, Any] = {
        "log_missing": log_missing,
        "log_start_offset": start_offset,
        "log_end_offset": end_offset,
        "parse_errors": parse_errors,
        "unknown_length_puts": unknown_length_puts,
        "aws_chunked_puts": aws_chunked_puts,
        "total_requests": total_reqs,
        "counts": counts,
        "http_errors_unexpected": http_errors_unexpected,
        "http_503_count": http_503_count,
        "head_404_probe_count": head_404_probe_count,
        "head_404_pre_put_probe_count": head_404_pre_put_probe_count,
        "head_404_data_files": head_404_data_files,
        "put_payload_bytes": put_payload_bytes,
        "put_bytes_by_ext": put_bytes_by_ext,
        "failed_put_bytes": failed_put_bytes,
        "post_ctrl_bytes": post_ctrl_bytes,
        "req_wire_bytes": req_wire_bytes,
        "http_header_overhead_bytes": max(0, req_wire_bytes - put_payload_bytes - failed_put_bytes - post_ctrl_bytes),
        "resp_bytes": resp_bytes,
        "body_bytes": body_bytes,
        "get_body_bytes": get_body_bytes,
        "latency_p50_ms": round(float(np.percentile(durations_ms, 50)), 3) if durations_ms else 0.0,
        "latency_p95_ms": round(float(np.percentile(durations_ms, 95)), 3) if durations_ms else 0.0,
        "estimated_s3_request_usd": round(est_usd, 8),
    }
    if capture_put_uris:
        out["put_uris"] = put_uris
    return out


class S3AccountingWindow:
    """Captura requisições S3 ocorridas entre __enter__ e __exit__ via byte offset no JSONL."""

    def __init__(
        self,
        log_path: str | None = None,
        settle_s: float = 0.15,
        capture_put_uris: bool = False,
    ) -> None:
        self.log_path = Path(log_path or os.environ.get("PROXY_LOG_PATH", "/proxy-logs/access.jsonl"))
        self.settle_s = settle_s
        self.capture_put_uris = capture_put_uris
        self._start_offset = 0
        self._end_offset = 0
        self.summary: dict[str, Any] = {}

    def __enter__(self) -> "S3AccountingWindow":
        time.sleep(self.settle_s)
        self._start_offset = self.log_path.stat().st_size if self.log_path.exists() else 0
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        time.sleep(self.settle_s)
        if not self.log_path.exists():
            self._end_offset = 0
            self.summary = parse_s3_jsonl_text(
                "", start_offset=0, end_offset=0, log_missing=True, capture_put_uris=self.capture_put_uris
            )
            return
        self._end_offset = self.log_path.stat().st_size
        raw = ""
        if self._end_offset > self._start_offset:
            with self.log_path.open("rb") as fh:
                fh.seek(self._start_offset)
                raw = fh.read(self._end_offset - self._start_offset).decode("utf-8", errors="replace")
        self.summary = parse_s3_jsonl_text(
            raw,
            start_offset=self._start_offset,
            end_offset=self._end_offset,
            log_missing=False,
            capture_put_uris=self.capture_put_uris,
        )


def inspect_s3_prefix(bucket: str, prefix: str, include_key_sizes: bool = False) -> dict[str, Any]:
    """Inventaria objetos físicos no S3 por extensão (chamar FORA de S3AccountingWindow)."""
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    by_ext: dict[str, dict[str, int]] = {}
    total_files = 0
    total_bytes = 0
    sample_keys: dict[str, list[str]] = {}
    key_sizes: dict[str, int] = {}

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            size = int(obj["Size"])
            total_files += 1
            total_bytes += size
            if include_key_sizes:
                key_sizes[key] = size
            suffix = Path(key).suffix.lower() or "<noext>"
            entry = by_ext.setdefault(suffix, {"count": 0, "bytes": 0})
            entry["count"] += 1
            entry["bytes"] += size
            if suffix in (".bin", ".puffin", ".parquet", ".json", ".avro"):
                samples = sample_keys.setdefault(suffix, [])
                if len(samples) < 5:
                    samples.append(key)

    res: dict[str, Any] = {
        "prefix": prefix,
        "total_files": total_files,
        "total_bytes": total_bytes,
        "by_ext": by_ext,
        "sample_keys": sample_keys,
    }
    if include_key_sizes:
        res["key_sizes"] = key_sizes
    return res
