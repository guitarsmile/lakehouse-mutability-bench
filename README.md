# lakehouse-mutability-bench

Reproducible empirical benchmark investigating how **spatial mutation locality (at a fixed churn rate `p`)** and **cloud object-storage latency (`25 ms` S3 RTT)** govern write amplification, read degradation, connector overhead, and catalog WAL across modern 2026 Lakehouse table formats.

- **Published Technical Article:**
  - English: [The Physics of Lakehouse Mutability: Why Spatial Locality and 25 ms of Cloud Latency Flip Delta Lake, Apache Iceberg v3, and DuckLake](https://danielafonso.dev/en/posts/lakehouse-mutability-locality-cloud-latency/)
  - Português (PT-BR): [A Física da Mutabilidade em Lakehouses](https://danielafonso.dev/posts/mutabilidade-lakehouse-localidade-latencia-nuvem/)

---

## Evaluated Targets & Software Stack (`Contract v1.3`)

All seven targets start from an identical deterministic **32,000,000-row** base dataset (`64` Zstd-compressed Parquet files, `1,567.7–1,577.7 MB`, `< 0.7%` live byte spread, calibrated `1.045×` median rows/row-group parity at `7.5 MiB`):

| Target ID | Table Format & Mode | Write Engine | S3 / Catalog Path | Cross-Engine Cold Reader |
|---|---|---|---|---|
| `delta_cow` | **Delta Lake `4.4.1`** Copy-on-Write (`VACUUM` every 5 commits) | Apache Spark `4.0.5` | `Hadoop S3A 3.4.1` · S3 `_delta_log` | DuckDB `2.0.1` + Spark `4.0.5` |
| `delta_dv` | **Delta Lake `4.4.1`** Deletion Vectors (`.bin` Roaring64) | Apache Spark `4.0.5` | `Hadoop S3A 3.4.1` · S3 `_delta_log` | DuckDB `2.0.1` + Spark `4.0.5` |
| `iceberg_v2_mor` | **Apache Iceberg `1.12.0`** v2 Position-Delete Parquets | Apache Spark `4.0.5` | Native `S3FileIO` · PostgreSQL `17.12` JDBC | DuckDB `2.0.1` + Spark `4.0.5` |
| `iceberg_v3_dv` | **Apache Iceberg `1.12.0`** v3 Puffin Deletion Vectors | Apache Spark `4.0.5` | Native `S3FileIO` · PostgreSQL `17.12` JDBC | DuckDB `2.0.1` + Spark `4.0.5` |
| `iceberg_v3_s3a` | **Apache Iceberg `1.12.0`** v3 Puffin DVs *(connector control)* | Apache Spark `4.0.5` | `HadoopFileIO / S3A` · PostgreSQL `17.12` JDBC | DuckDB `2.0.1` + Spark `4.0.5` |
| `ducklake_puffin` | **DuckLake `1.1`** Puffin DVs (`WRITE_DELETION_VECTORS`, `inlining=0`) | DuckDB `2.0.1` | `httpfs` S3 · PostgreSQL `17.12` catalog | DuckDB `2.0.1` |
| `ducklake_inline` | **DuckLake `1.1`** Data Inlining (`DATA_INLINING_ROW_LIMIT = 100k`) | DuckDB `2.0.1` | `httpfs` S3 · PostgreSQL `17.12` catalog + rows | DuckDB `2.0.1` |

**Infrastructure & Measurement Controls:**
- **L7 HTTP Wire-Tap (`nginx 1.27.5` → `RustFS 1.0.7`):** records every S3 request (`4,065,953` raw JSONL lines across certified runs), stratifying `PUT_OBJECT` payload bytes by extension (`.parquet`, `.bin`/`.puffin`, `meta + .other`) while excluding SigV4 headers, failed uploads, and `DeleteObjects` control bodies.
- **PostgreSQL `17.12` Accounting:** captures global instance WAL advancement (`pg_wal_lsn_diff`), active vs. historical inlined row counts (`WHERE _ducklake_end_snapshot IS NULL`), relation sizes, and 3-second idle WAL baselines.
- **Cold-Read Isolation & Relational Oracle:** `1 fresh DuckDB process per query` after guest `drop_caches` over a KVM disk configured with `cache='none' io='native'` (preventing host RAM page-cache leakage). Every target passes bidirectional **`EXCEPT ALL`** (`0` extra rows, `0` missing rows) against an independent relational oracle at commit 100 and post-compaction.
- **Calibrated Network Counterfactual:** FIFO `tc netem` (`limit 100000`, zero packet reordering) validated before each run and `--resume` session with a `16 MiB` SHA-256 round-trip probe.

---

## Frozen Provenance (`v1.3`)

Every official artifact embeds and verifies the exact source tree, container image digests (`5/5` `@sha256:` images + `10/10` SHA-256 verified Maven JARs), and input Parquet SHA-256 manifests:

- **`code_sha256` (`32` tracked files):** `1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`
- **`running_images_sha256` (`5` active containers):** `27773314e7ee24cbc370e1ecbe090532d9a44abdf56fd0c3fd64606a1d55377e`
- **`base_manifest_sha256` (`32M` base dataset):** `d343cd23765755cedde21f67f97ec5481940408eccae8fa130224f334d6b79d8`

### Certified Artifact Pack (`Part 1`)

Raw JSON summaries, relational oracles, and compressed proxy logs (`v1.3-certified-results.tar.gz`, `~54 MiB`) are distributed via the **[GitHub Release `v1.3`](https://github.com/guitarsmile/lakehouse-mutability-bench/releases/tag/v1.3)** asset rather than committed into Git:

- `results/occupancy_sweep_32m_v13.json` — Cell 0 (`32M` single-commit occupancy sweep across 11 `(p, locality)` points; `1,648.8 MB` uniform vs. `233.5 MB` Lomax at `p = 0.2%` = **`7.06×` reduction**; `11/11` exact deterministic boundary matches).
- `results/v13_full32m_init_parity/summary.json` — `cp=0` physical parity gate across all 7 targets on `32M` rows (`64` Zstd files, `1.045×` row-group median ratio).
- `results/v13_dryrun_uniform_0ms/`, `results/v13_dryrun_lomax_0ms/`, `results/v13_dryrun_lomax_25ms/` — `2M × 10`-commit validation gates and paired latency control (`+oracle.json` + raw `access.jsonl.gz`).
- `results/v13_full32m_uniform_0ms/` — Cell 1 (`32M × 100` commits, `uniform`, `0 ms` S3 RTT, `+oracle.json`).
- `results/v13_full32m_lomax_0ms/` — Cell 2 (`32M × 100` commits, `lomax_recency`, `0 ms` S3 RTT, `+oracle.json`).
- `results/v13_full32m_lomax_25ms/` — Cell 3 (`32M × 100` commits, `lomax_recency`, `25 ms` S3 RTT, `+access.jsonl.gz` with `3,659,244` reconciled HTTP log lines).

---

## Technical Documentation (`docs/`)

1. [01 — Theoretical Foundations & Related Work](docs/01-theoretical-foundations.md) — RUM Conjecture, Cárdenas (1975), Yao (1977) exact hypergeometric block occupancy, Christodoulakis (1983/1984), Differential Files (1976), Positional Delta Trees (SIGMOD 2010), Roaring64 / Puffin / `.bin` framing, Lethe (SIGMOD 2020), and Shneiderman (1973).
2. [02 — Methodology & Experimental Contract (`v1.3`)](docs/02-methodology-and-contract.md) — Hardware isolation, pinned container/JAR digests, S3 & PostgreSQL accounting rules, cold-read isolation, Part 2 protocols (Cells 5–8), and *Threats to Validity*.
3. [03 — Engineering Lab Notes (`v1.0 → v1.3`)](docs/03-engineering-lab-notes.md) — Diagnostic log of 12 benchmark pitfalls uncovered during harness calibration (compression skew, S3A `HEAD`/`LIST` probes, `tc netem` FIFO sizing, row-group calibration, Puffin double-counting, and the 85-second HTTP stream resume).
4. [04 — Official Phase 2 Results (`v1.3`)](docs/04-phase2-results.md) — Full tables for parity gates, Cell 0, Cell 1, Cell 2, Cell 3, cross-engine `DV Read Amplification`, wire-timeline forensics, and LGPD/GDPR post-`REORG` object retention.
5. [05 — Figures & Reproducibility Guide](docs/05-figures-and-reproducibility.md) — Mapping between raw JSON/JSONL artifacts and the 6 deterministic bilingual SVGs (`scripts/generate_editorial_svgs.py`) + quantitative claim verifier (`scripts/verify_article_claims.py`).

---

## Quick Verification & Full Reproduction

### 1. Offline Audit & Figure Regeneration (No VM or Docker Required)

After extracting `v1.3-certified-results.tar.gz` at the repository root:

```bash
# Unit tests for sampling, Yao occupancy, Delta Z85, Iceberg v3 descriptors, S3 parser, and OLS math
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. pytest -p no:cacheprovider -v tests/test_v13_contract.py

# Reconcile all 8 certified summaries, 4 oracles, and 4.07M raw HTTP log lines byte-for-byte
PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_artifacts.py --results-dir results --require-article-v1-pack
# Expected: Summary: 18 OK | 0 WARN | 0 FAIL

# Independently recompute all 35 quantitative ratios and metrics cited in Part 1
PYTHONDONTWRITEBYTECODE=1 python3 scripts/verify_article_claims.py --results-dir results

# Deterministically regenerate all 6 bilingual SVGs (EN + PT-BR) and Open Graph cards
PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_editorial_svgs.py --results-dir results --out-dir ./editorial_assets
```

### 2. Full Benchmark Execution (Isolated Linux Host / KVM Sandbox)

```bash
# Build and start pinned 5-container stack
make build
make up

# Execute Part 1 validation gates and core cells (orchestrate.py runs on the host and drives the containers)
make dryrun                                                                 # v13_dryrun_uniform_0ms + v13_dryrun_lomax_25ms
python3 bench/orchestrate.py \
  --run-id v13_dryrun_lomax_0ms --scale dryrun --dist lomax_recency --netem off --pg-netem off
make occupancy-sweep                                                        # Cell 0 (occupancy_sweep_32m_v13.json)
make test-v13-gates                                                         # Cross-gate acceptance check
make init-parity-32m                                                        # 32M cp=0 physical parity gate
python3 bench/orchestrate.py --cell v13_full32m_uniform_0ms --resume        # Cell 1 (uniform, 0 ms)
python3 bench/orchestrate.py --cell v13_full32m_lomax_0ms --resume          # Cell 2 (lomax_recency, 0 ms)
python3 bench/orchestrate.py --cell v13_full32m_lomax_25ms --resume         # Cell 3 (lomax_recency, 25 ms)

# Part 2 extension protocols (Cells 4–8; see docs/02-methodology-and-contract.md before running Cell 7)
make cell6-sensitivity  # Cell 6: 6-point S3 {0,15,30 ms} × PG {0,5 ms} RTT grid + OLS
make cell8-replicates   # Cell 8: 3 balanced-order replicates + paired deltas
make cell7-tstar        # Cell 7: independent compaction horizons T ∈ {10,25,50,100}
make reproduce          # Full gates + Cells 1–4 (includes Cell 4 uniform_25ms)
make cell5-100m         # Cell 5: 100M-row × 10-commit scale check (inlining=250k)
```

---

## License

MIT — see [LICENSE](LICENSE).
