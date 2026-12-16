"""Limpeza seletiva segura de prefixos S3 e bancos PostgreSQL (Contrato v1.3).

Proteções rígidas:
- Allowlist estrita de prefixos S3 removíveis (recusa qualquer prefixo fora de runs/, runs_iceberg/,
  runs_iceberg_s3a/ e pilot/ — impossível apagar datasets/ mesmo passando prefixo curto como 'd' ou '').
- Verifica `Errors` no retorno de `s3.delete_objects()` (nunca ignora falha parcial em HTTP 200).
- Usa `starts_with(datname, %s)` no PostgreSQL (imune a curingas `_` e `%` do `LIKE`).
"""

from __future__ import annotations

import argparse
import os

from bench.s3_accounting import delete_s3_prefix_checked

ALLOWED_DELETE_ROOTS = ("runs/", "runs_iceberg/", "runs_iceberg_s3a/", "pilot/")
PROTECTED_PG_DBS = ("postgres", "ducklake_catalog", "iceberg_catalog")


def validate_deletable_prefix(prefix: str) -> str:
    clean = prefix.lstrip("/")
    if not clean or not any(clean.startswith(root) for root in ALLOWED_DELETE_ROOTS):
        raise ValueError(
            f"Proteção ativa: prefixo '{prefix}' fora da allowlist {ALLOWED_DELETE_ROOTS}. Recusado."
        )
    return clean


def drop_pg_databases_with_prefix(prefix: str) -> list[str]:
    import psycopg

    if not prefix or not prefix.startswith("dl_"):
        raise ValueError(f"Proteção ativa: prefixo de banco PG deve iniciar com 'dl_', recebido: {prefix!r}")
    dsn = (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname=postgres user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    dropped: list[str] = []
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT datname FROM pg_database WHERE starts_with(datname, %s)", (prefix,))
        dbs = [r[0] for r in cur.fetchall()]
        for db in dbs:
            if db in PROTECTED_PG_DBS:
                continue
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = %s AND pid <> pg_backend_pid()",
                (db,),
            )
            cur.execute(f'DROP DATABASE IF EXISTS "{db}"')
            dropped.append(db)
    return dropped


def clean_iceberg_namespace(ns: str) -> int:
    import psycopg

    dsn = (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname=iceberg_catalog user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.iceberg_tables')")
        if cur.fetchone()[0] is None:
            return 0
        cur.execute("DELETE FROM iceberg_tables WHERE table_namespace = %s", (ns,))
        deleted_rows = cur.rowcount
        cur.execute("DELETE FROM iceberg_namespace_properties WHERE namespace = %s", (ns,))
        return deleted_rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefixes", nargs="+", required=True, help="Prefixos S3 sob runs/, runs_iceberg*, pilot/")
    parser.add_argument("--pg-db-prefixes", nargs="*", default=[], help="Prefixos de DBs PG DuckLake (dl_*)")
    parser.add_argument("--iceberg-namespaces", nargs="*", default=[], help="Namespaces Iceberg JDBC a limpar")
    args = parser.parse_args()

    bucket = os.environ["S3_BUCKET"]
    for p in args.prefixes:
        safe_p = validate_deletable_prefix(p)
        n = delete_s3_prefix_checked(bucket, safe_p)
        print(f"S3 deleted {n} objects under s3://{bucket}/{safe_p}")

    for dbp in args.pg_db_prefixes:
        dropped = drop_pg_databases_with_prefix(dbp)
        print(f"PG dropped DBs matching starts_with({dbp!r}): {dropped}")

    for ns in args.iceberg_namespaces:
        cnt = clean_iceberg_namespace(ns)
        print(f"Iceberg JDBC removed {cnt} table entries in namespace '{ns}'")


if __name__ == "__main__":
    main()
