"""Contrato Experimental v1.3: escalas, manifestos imutáveis de células (0–8), faixas RTT e queries.

Alterações v1.2 -> v1.3 (pós-3ª curadoria independente):
- Identidade imutável de célula (`--cell` proíbe sobrescrever scale/dist/netem/pg_netem/targets).
- Adição do gate dedicado `v13_full32m_init_parity` (verifica layout físico `cp=0` de 32M nos 7 alvos
  antes de gastar horas nos 100 commits!).
- Manifestos completos da Célula 6 (6 pares S3 ∈ {0,15,30} × PG ∈ {0,5}) e Célula 8 (3 réplicas com
  ordem balanceada de alvos e seed_offset).
- Faixas RTT PG sem sobreposição entre `off` e `5ms` + validação de deslocamento frente ao baseline.
"""

from __future__ import annotations

from dataclasses import dataclass

CONTRACT_VERSION = "1.3"
TARGET_ROW_GROUP_ROWS = 125_000
# Calibrado empiricamente no parquet-mr (Spark 4.0.5 + Iceberg 1.12.0, Zstd):
# 7,5 MiB (7.864.320 B) produz 4 RGs/arquivo (~130.675 linhas/RG, 256 RGs totais) em 500k linhas
# (paridade 1,045x vs DuckLake 125.000) e 1 RG exato de 125.000 linhas em dry-run (paridade 1,000x).
TARGET_ROW_GROUP_BYTES = 7_864_320


@dataclass(frozen=True)
class ScaleProfile:
    name: str
    base_rows: int
    num_base_files: int
    row_group_size: int
    commits: int
    churn_fraction: float  # fração da tabela base alterada (U+D+I) por lote
    checkpoints: tuple[int, ...]
    read_reps: int
    cow_vacuum_interval: int
    inlining_limit: int
    compaction_target_bytes: int  # ~1.3× arquivo base: funde small files sem reescrever arquivos frios
    compaction_min_bytes: int     # ~0.65× arquivo base: arquivos frios saudáveis ficam intocados
    lomax_hot_fraction: float = 0.125
    lomax_alpha: float = 1.6

    @property
    def rows_per_file(self) -> int:
        assert self.base_rows % self.num_base_files == 0
        return self.base_rows // self.num_base_files

    @property
    def batch_total_rows(self) -> int:
        return int(round(self.base_rows * self.churn_fraction))

    @property
    def updates_per_batch(self) -> int:
        return int(round(self.batch_total_rows * 0.70))

    @property
    def deletes_per_batch(self) -> int:
        return int(round(self.batch_total_rows * 0.20))

    @property
    def inserts_per_batch(self) -> int:
        return self.batch_total_rows - self.updates_per_batch - self.deletes_per_batch


SCALES: dict[str, ScaleProfile] = {
    "dryrun": ScaleProfile(
        name="dryrun",
        base_rows=2_000_000,
        num_base_files=16,
        row_group_size=TARGET_ROW_GROUP_ROWS,
        commits=10,
        churn_fraction=0.005,  # 10.000 linhas/lote (7k U, 2k D, 1k I)
        checkpoints=(0, 1, 5, 10),
        read_reps=5,
        cow_vacuum_interval=5,
        inlining_limit=20_000,
        compaction_target_bytes=8 * 1024 * 1024,
        compaction_min_bytes=4 * 1024 * 1024,
    ),
    "full32m": ScaleProfile(
        name="full32m",
        base_rows=32_000_000,
        num_base_files=64,
        row_group_size=TARGET_ROW_GROUP_ROWS,
        commits=100,
        churn_fraction=0.002,  # 64.000 linhas/lote (44.8k U, 12.8k D, 6.4k I)
        checkpoints=(0, 1, 5, 10, 25, 50, 100),
        read_reps=5,
        cow_vacuum_interval=5,
        inlining_limit=100_000,
        compaction_target_bytes=32 * 1024 * 1024,
        compaction_min_bytes=16 * 1024 * 1024,
    ),
    "scale100m": ScaleProfile(
        name="scale100m",
        base_rows=100_000_000,
        num_base_files=64,
        row_group_size=TARGET_ROW_GROUP_ROWS,
        commits=10,
        churn_fraction=0.002,  # 200.000 linhas/lote (140k U, 40k D, 20k I)
        checkpoints=(0, 1, 5, 10),
        read_reps=5,
        cow_vacuum_interval=5,
        inlining_limit=250_000,
        compaction_target_bytes=96 * 1024 * 1024,
        compaction_min_bytes=48 * 1024 * 1024,
    ),
}

SEED = 20261210
VALID_DISTS = ("uniform", "lomax_recency")

SPARK_TARGETS = ("delta_cow", "delta_dv", "iceberg_v2_mor", "iceberg_v3_dv", "iceberg_v3_s3a")
DUCKLAKE_TARGETS = ("ducklake_puffin", "ducklake_inline")
ALL_TARGETS = SPARK_TARGETS + DUCKLAKE_TARGETS
DEFAULT_TARGETS = ALL_TARGETS

# Ordens balanceadas para as 3 réplicas da Célula 8 (mitiga viés de ordem fixa)
BALANCED_ORDERS: tuple[tuple[str, ...], ...] = (
    ("delta_cow", "delta_dv", "iceberg_v2_mor", "iceberg_v3_dv", "iceberg_v3_s3a", "ducklake_puffin", "ducklake_inline"),
    ("ducklake_inline", "iceberg_v3_dv", "delta_dv", "ducklake_puffin", "iceberg_v2_mor", "delta_cow", "iceberg_v3_s3a"),
    ("iceberg_v3_s3a", "ducklake_puffin", "delta_cow", "iceberg_v2_mor", "ducklake_inline", "delta_dv", "iceberg_v3_dv"),
)

# Manifestos imutáveis por célula (mesma fonte da verdade para execução e validação pytest)
CELL_MANIFESTS: dict[str, dict[str, object]] = {
    # Gates v1.3 (dryrun)
    "v13_dryrun_uniform_0ms": {
        "scale": "dryrun", "dist": "uniform", "netem": "off", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_dryrun_lomax_25ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    # Gate discriminante de paridade física cp=0 em 32M (500k linhas/arquivo) ANTES dos 100 commits
    "v13_full32m_init_parity": {
        "scale": "full32m", "dist": "uniform", "netem": "off", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": True, "seed_offset": 0,
    },
    # Células 1–4 (matriz fatorial full32m × 100 commits)
    "v13_full32m_uniform_0ms": {
        "scale": "full32m", "dist": "uniform", "netem": "off", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_full32m_lomax_0ms": {
        "scale": "full32m", "dist": "lomax_recency", "netem": "off", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_full32m_lomax_25ms": {
        "scale": "full32m", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_full32m_uniform_25ms": {
        "scale": "full32m", "dist": "uniform", "netem": "25ms", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    # Célula 5 (invariância de escala 100M com inlining efetivo = 250k)
    "v13_scale100m_uniform_25ms": {
        "scale": "scale100m", "dist": "uniform", "netem": "25ms", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    # Célula 6 — Matriz completa de sensibilidade RTT: S3 ∈ {off, 15ms, 30ms} × PG ∈ {off, 5ms}
    "v13_sens_s3_off_pg_off": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "off", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_sens_s3_15ms_pg_off": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "15ms", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_sens_s3_30ms_pg_off": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "30ms", "pg_netem": "off",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_sens_s3_off_pg_5ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "off", "pg_netem": "5ms",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_sens_s3_15ms_pg_5ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "15ms", "pg_netem": "5ms",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    "v13_sens_s3_30ms_pg_5ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "30ms", "pg_netem": "5ms",
        "targets": ALL_TARGETS, "init_only": False, "seed_offset": 0,
    },
    # Célula 8 — 3 réplicas independentes com ordem balanceada de alvos e seeds distintas
    "v13_rep1_dryrun_lomax_25ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "targets": BALANCED_ORDERS[0], "init_only": False, "seed_offset": 1000,
    },
    "v13_rep2_dryrun_lomax_25ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "targets": BALANCED_ORDERS[1], "init_only": False, "seed_offset": 2000,
    },
    "v13_rep3_dryrun_lomax_25ms": {
        "scale": "dryrun", "dist": "lomax_recency", "netem": "25ms", "pg_netem": "off",
        "targets": BALANCED_ORDERS[2], "init_only": False, "seed_offset": 3000,
    },
}

# Janelas disjuntas de calibração RTT por regime de netem (HEAD mediana S3 e SELECT 1 PG, em ms)
NETEM_HEAD_BOUNDS_MS: dict[str, tuple[float, float]] = {
    "off": (0.0, 8.0),
    "15ms": (12.0, 21.0),
    "25ms": (22.0, 31.0),
    "30ms": (27.5, 38.0),
}

PG_NETEM_BOUNDS_MS: dict[str, tuple[float, float]] = {
    "off": (0.0, 2.5),
    "3ms": (2.6, 7.5),
    "5ms": (4.5, 11.0),
}

REGIONS = ("US-EAST", "US-WEST", "EU-WEST", "EU-CENTRAL", "AP-SOUTH", "SA-EAST")
COUNTRIES = ("US", "DE", "BR", "GB", "IN", "FR", "JP", "CA", "NL", "AU")
CURRENCIES = ("USD", "EUR", "BRL", "GBP", "INR", "JPY")
STATUSES = ("CREATED", "AUTHORIZED", "CAPTURED", "SHIPPED", "DELIVERED", "REFUNDED", "CANCELLED")
PAYMENTS = ("CARD_CREDIT", "CARD_DEBIT", "PIX", "SEPA", "ACH", "WALLET")
SOURCES = ("web", "ios", "android", "api", "pos")

COLUMNS_ORDER = (
    "order_id",
    "customer_id",
    "merchant_id",
    "created_ts",
    "updated_ts",
    "region",
    "country",
    "currency",
    "status",
    "payment_method",
    "amount_cents",
    "updated_seq",
    "event_uuid",
    "attributes_json",
)


def get_scale(name: str) -> ScaleProfile:
    if name not in SCALES:
        raise ValueError(f"Escala inválida '{name}'. Opções: {sorted(SCALES)}")
    return SCALES[name]


def point_lookup_ids(profile: ScaleProfile) -> list[int]:
    """10 chaves determinísticas espalhadas do início ao fim da tabela (frias + quentes)."""
    step = profile.base_rows // 10
    return [i * step + 137 for i in range(10)]


def range_bounds(profile: ScaleProfile) -> tuple[int, int]:
    """Faixa fixa a partir de 90% da base inicial + inserts posteriores (seletividade auditada por checkpoint)."""
    lo = int(profile.base_rows * 0.90) + 1
    hi = profile.base_rows + profile.commits * profile.inserts_per_batch + 1_000_000
    return lo, hi


def duckdb_checksum_sql(table_expr: str) -> str:
    """Assinatura auxiliar de integridade (COUNT + 3 SUMs + soma de 4 blocos de 28 bits do MD5 com COALESCE)."""
    return f"""
    WITH hashed AS (
        SELECT
            order_id,
            amount_cents,
            updated_seq,
            md5(concat_ws('|',
                COALESCE(CAST(order_id AS VARCHAR), '<N>'),
                COALESCE(CAST(customer_id AS VARCHAR), '<N>'),
                COALESCE(CAST(merchant_id AS VARCHAR), '<N>'),
                COALESCE(CAST(created_ts AS VARCHAR), '<N>'),
                COALESCE(CAST(updated_ts AS VARCHAR), '<N>'),
                COALESCE(region, '<N>'),
                COALESCE(country, '<N>'),
                COALESCE(currency, '<N>'),
                COALESCE(status, '<N>'),
                COALESCE(payment_method, '<N>'),
                COALESCE(CAST(amount_cents AS VARCHAR), '<N>'),
                COALESCE(CAST(updated_seq AS VARCHAR), '<N>'),
                COALESCE(event_uuid, '<N>'),
                COALESCE(attributes_json, '<N>')
            )) AS h
        FROM {table_expr}
    )
    SELECT
        COUNT(*) AS row_count,
        CAST(SUM(amount_cents) AS BIGINT) AS sum_amount_cents,
        CAST(SUM(order_id) AS BIGINT) AS sum_order_id,
        CAST(SUM(updated_seq) AS BIGINT) AS sum_updated_seq,
        CAST(SUM(CAST(('0x' || substr(h, 1, 7)) AS BIGINT)) AS BIGINT) AS sum_h0,
        CAST(SUM(CAST(('0x' || substr(h, 8, 7)) AS BIGINT)) AS BIGINT) AS sum_h1,
        CAST(SUM(CAST(('0x' || substr(h, 15, 7)) AS BIGINT)) AS BIGINT) AS sum_h2,
        CAST(SUM(CAST(('0x' || substr(h, 22, 7)) AS BIGINT)) AS BIGINT) AS sum_h3
    FROM hashed
    """


def spark_checksum_sql(table_expr: str) -> str:
    return f"""
    WITH hashed AS (
        SELECT
            order_id,
            amount_cents,
            updated_seq,
            md5(concat_ws('|',
                COALESCE(CAST(order_id AS STRING), '<N>'),
                COALESCE(CAST(customer_id AS STRING), '<N>'),
                COALESCE(CAST(merchant_id AS STRING), '<N>'),
                COALESCE(CAST(created_ts AS STRING), '<N>'),
                COALESCE(CAST(updated_ts AS STRING), '<N>'),
                COALESCE(region, '<N>'),
                COALESCE(country, '<N>'),
                COALESCE(currency, '<N>'),
                COALESCE(status, '<N>'),
                COALESCE(payment_method, '<N>'),
                COALESCE(CAST(amount_cents AS STRING), '<N>'),
                COALESCE(CAST(updated_seq AS STRING), '<N>'),
                COALESCE(event_uuid, '<N>'),
                COALESCE(attributes_json, '<N>')
            )) AS h
        FROM {table_expr}
    )
    SELECT
        COUNT(*) AS row_count,
        CAST(SUM(amount_cents) AS BIGINT) AS sum_amount_cents,
        CAST(SUM(order_id) AS BIGINT) AS sum_order_id,
        CAST(SUM(updated_seq) AS BIGINT) AS sum_updated_seq,
        CAST(SUM(CAST(conv(substr(h, 1, 7), 16, 10) AS BIGINT)) AS BIGINT) AS sum_h0,
        CAST(SUM(CAST(conv(substr(h, 8, 7), 16, 10) AS BIGINT)) AS BIGINT) AS sum_h1,
        CAST(SUM(CAST(conv(substr(h, 15, 7), 16, 10) AS BIGINT)) AS BIGINT) AS sum_h2,
        CAST(SUM(CAST(conv(substr(h, 22, 7), 16, 10) AS BIGINT)) AS BIGINT) AS sum_h3
    FROM hashed
    """


def analytical_queries(table_expr: str, profile: ScaleProfile) -> dict[str, str]:
    ids_csv = ", ".join(str(i) for i in point_lookup_ids(profile))
    lo, hi = range_bounds(profile)
    return {
        "q1_point_lookup": (
            f"SELECT order_id, status, amount_cents, updated_seq "
            f"FROM {table_expr} "
            f"WHERE order_id IN ({ids_csv}) "
            f"ORDER BY order_id"
        ),
        "q2_recent_range_agg": (
            f"SELECT region, status, COUNT(*) AS cnt, CAST(SUM(amount_cents) AS BIGINT) AS total_cents "
            f"FROM {table_expr} "
            f"WHERE order_id BETWEEN {lo} AND {hi} "
            f"GROUP BY region, status "
            f"ORDER BY region, status"
        ),
        "q3_full_scan_agg": (
            f"SELECT region, payment_method, COUNT(*) AS cnt, CAST(SUM(amount_cents) AS BIGINT) AS total_cents "
            f"FROM {table_expr} "
            f"GROUP BY region, payment_method "
            f"ORDER BY region, payment_method"
        ),
    }
