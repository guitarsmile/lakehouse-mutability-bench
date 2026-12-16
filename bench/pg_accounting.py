"""Instrumentação rigorosa do PostgreSQL 17 (Contrato Experimental v1.3).

Melhorias v1.3:
- Distingue tabelas REAIS de dados *inlined* registradas em `ducklake_inlined_data_tables`
  (excluindo a tabela de registro `ducklake_inlined_data_tables` e tabelas de deleção)
  e conta linhas vivas (`WHERE end_snapshot IS NULL`) e totais — eliminando o falso positivo
  no controle negativo `ducklake_puffin` (`DATA_INLINING_ROW_LIMIT = 0`).
- Adiciona `measure_pg_idle_wal()` para medir ruído de fundo da instância PG.
"""

from __future__ import annotations

import os
import time
from typing import Any

import psycopg
from psycopg import sql as pgsql


def _pg_dsn(dbname: str) -> str:
    return (
        f"host={os.environ['POSTGRES_HOST']} port={os.environ['POSTGRES_PORT']} "
        f"dbname={dbname} user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )


def snapshot_pg_state(dbname: str) -> dict[str, Any]:
    """Coleta LSN do WAL, tamanho do DB, tabelas/linhas inlined reais via catálogo DuckLake e pg_stat_database."""
    with psycopg.connect(_pg_dsn(dbname)) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_current_wal_lsn()::text, pg_database_size(current_database())")
        wal_lsn, db_size = cur.fetchone()

        cur.execute(
            """
            SELECT xact_commit, xact_rollback, blks_read, blks_hit,
                   tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted
            FROM pg_stat_database
            WHERE datname = current_database()
            """
        )
        stat_row = cur.fetchone()
        stat_cols = (
            "xact_commit",
            "xact_rollback",
            "blks_read",
            "blks_hit",
            "tup_returned",
            "tup_fetched",
            "tup_inserted",
            "tup_updated",
            "tup_deleted",
        )
        db_stats = dict(zip(stat_cols, [int(v or 0) for v in stat_row])) if stat_row else {}

        # Descobre nomes exatos das tabelas reais de dados inlined no catálogo DuckLake (nunca via substring!)
        inlined_data_relnames: set[str] = set()
        cur.execute("SELECT to_regclass('public.ducklake_inlined_data_tables')")
        if cur.fetchone()[0] is not None:
            cur.execute("SELECT table_name FROM ducklake_inlined_data_tables")
            for (tname,) in cur.fetchall():
                if tname:
                    inlined_data_relnames.add(str(tname))

        cur.execute(
            """
            SELECT n.nspname, c.relname, pg_total_relation_size(c.oid) AS total_bytes
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND c.relkind IN ('r', 'p')
            """
        )
        inlined_data_bytes = 0
        inlined_delete_bytes = 0
        metadata_bytes = 0
        rel_count = 0
        inlined_tables_found: list[tuple[str, str]] = []

        for nspname, relname, sz in cur.fetchall():
            rel_count += 1
            sz_i = int(sz or 0)
            r_str = str(relname)
            if r_str in inlined_data_relnames:
                inlined_data_bytes += sz_i
                inlined_tables_found.append((str(nspname), r_str))
            elif r_str.startswith("ducklake_inlined_delete"):
                inlined_delete_bytes += sz_i
            else:
                metadata_bytes += sz_i

        # Conta linhas vivas (end_snapshot/_ducklake_end_snapshot IS NULL) e totais nas tabelas reais de dados inlined
        inlined_rows_active = 0
        inlined_rows_total = 0
        for nsp, rel in inlined_tables_found:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                  AND column_name IN ('_ducklake_end_snapshot', 'end_snapshot')
                ORDER BY CASE column_name WHEN '_ducklake_end_snapshot' THEN 0 ELSE 1 END
                LIMIT 1
                """,
                (nsp, rel),
            )
            col_row = cur.fetchone()
            if not col_row:
                raise RuntimeError(f"Coluna de snapshot final ausente em {nsp}.{rel}")
            end_col = str(col_row[0])
            cur.execute(
                pgsql.SQL("SELECT COUNT(*), COUNT(*) FILTER (WHERE {} IS NULL) FROM {}.{}").format(
                    pgsql.Identifier(end_col), pgsql.Identifier(nsp), pgsql.Identifier(rel)
                )
            )
            tot_r, act_r = cur.fetchone()
            inlined_rows_total += int(tot_r or 0)
            inlined_rows_active += int(act_r or 0)

    return {
        "dbname": dbname,
        "wal_lsn": str(wal_lsn),
        "db_size_bytes": int(db_size or 0),
        "relation_count": rel_count,
        "inlined_data_table_count": len(inlined_tables_found),
        "inlined_data_table_bytes": inlined_data_bytes,
        "inlined_data_rows_active": inlined_rows_active,
        "inlined_data_rows_total": inlined_rows_total,
        "inlined_delete_table_bytes": inlined_delete_bytes,
        "metadata_tables_bytes": metadata_bytes,
        "stats": db_stats,
    }


def diff_pg_states(dbname: str, before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    with psycopg.connect(_pg_dsn(dbname)) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)::bigint",
            (after["wal_lsn"], before["wal_lsn"]),
        )
        wal_bytes_delta = int(cur.fetchone()[0] or 0)

    stat_deltas = {
        k: int(after["stats"].get(k, 0)) - int(before["stats"].get(k, 0))
        for k in before["stats"].keys()
    }
    return {
        "dbname": dbname,
        "wal_bytes_delta": wal_bytes_delta,
        "db_size_bytes_after": after["db_size_bytes"],
        "db_size_bytes_delta": after["db_size_bytes"] - before["db_size_bytes"],
        "inlined_data_table_count_after": after["inlined_data_table_count"],
        "inlined_data_table_bytes_after": after["inlined_data_table_bytes"],
        "inlined_data_rows_active_after": after["inlined_data_rows_active"],
        "inlined_data_rows_total_after": after["inlined_data_rows_total"],
        "inlined_delete_table_bytes_after": after["inlined_delete_table_bytes"],
        "metadata_tables_bytes_after": after["metadata_tables_bytes"],
        "stat_deltas": stat_deltas,
    }


def measure_pg_idle_wal(dbname: str = "postgres", duration_s: float = 3.0) -> dict[str, Any]:
    """Janela ociosa de controle para quantificar ruído de fundo do WAL na instância PostgreSQL."""
    with psycopg.connect(_pg_dsn(dbname)) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_current_wal_lsn()::text")
        lsn0 = str(cur.fetchone()[0])
    time.sleep(duration_s)
    with psycopg.connect(_pg_dsn(dbname)) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_current_wal_lsn()::text")
        lsn1 = str(cur.fetchone()[0])
        cur.execute("SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)::bigint", (lsn1, lsn0))
        delta = int(cur.fetchone()[0] or 0)
    return {"duration_s": duration_s, "idle_wal_bytes": delta}


class PGAccountingWindow:
    """Captura delta exato de WAL, storage, linhas inlined reais e contadores no PostgreSQL 17."""

    def __init__(self, dbname: str) -> None:
        self.dbname = dbname
        self._before: dict[str, Any] = {}
        self.summary: dict[str, Any] = {}

    def __enter__(self) -> "PGAccountingWindow":
        self._before = snapshot_pg_state(self.dbname)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        after = snapshot_pg_state(self.dbname)
        self.summary = diff_pg_states(self.dbname, self._before, after)
