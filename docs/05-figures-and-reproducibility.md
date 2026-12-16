# 05 — Figures & Reproducibility Guide (`Contract v1.3`)

**Project:** `lakehouse-mutability-bench`  
**Author:** Daniel Taborda Afonso  
**Frozen Contract:** `v1.3` (`code_sha256 = 1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`)

---

## 1. End-to-End Traceability From Raw Artifacts to Published Figures

Every chart and quantitative ratio published in Part 1 ([EN](https://danielafonso.dev/en/posts/lakehouse-mutability-locality-cloud-latency/) / [PT-BR](https://danielafonso.dev/posts/mutabilidade-lakehouse-localidade-latencia-nuvem/)) is generated deterministically from the certified `results/` directory without hardcoded numbers:

| Figure Stem (`*-en.svg`, `*-pt.svg`) | Primary Input Artifacts | Key Metrics Plotted |
|---|---|---|
| **`01-occupancy-cliff`** | `results/occupancy_sweep_32m_v13.json` | 11 single-`MERGE` points on `32M` rows (`41/64` at `m=64` up to `64/64` uniform vs. `9/64` Lomax at `p=0.2%` = `7.06×`), exact Yao (1977) curve, and real-bounds Monte Carlo `p05–p95` band. |
| **`02-where-cost-lives`** | `results/v13_full32m_uniform_0ms/summary.json`, `results/v13_full32m_lomax_0ms/summary.json` | Stratified S3 `PUT` payload (`.parquet`, `.bin`/`.puffin`, `meta+.other`), S3 DML request counts (`1.46M` / `1.25M` in `delta_dv`), historical Puffin stock (`15.38 GB`), and PostgreSQL WAL + logical row versions (`5.12M` versions, `1.26 GB` post-flush). |
| **`03-debt-and-recovery`** | `C2` & `C3` `summary.json` (`checkpoints["0".."100"|"post_compact"]`) | Ordinal cold DuckDB `Q2` trajectories (`0 ms` linear vs. `25 ms` log scale), native compaction times & rewritten bytes, and post-`REORG` physical retention (`713` unreferenced `.parquet` files of `521.3 MB` + `198` `.bin` files of `297.8 MB`). |
| **`04-cloud-latency-inversion`** | `C2`, `C3`, and `v13_dryrun_lomax_25ms` `summary.json` | Paired `0 ms → 25 ms` DML (+`VACUUM`) flip (`delta_dv` `10.87×`, losing `5.83×` to `delta_cow`), `+31.25%` `S3A` connector tax inside Iceberg v3, `cdc_load_s`/`dml_tx_s` split in `ducklake_inline`, `2M@10 → 32M@10 → 32M@100` progression, and `Q3` vs. `Q1`/`Q2` `PIN_SNAPSHOT` asymmetry. |
| **`05-architecture-decision-matrix`** | `C0`, `C1`, `C2`, and `C3` `summary.json` | Qualitative architectural matrix across spatial locality and cloud RTT/commit rate, explicitly separating measured quadrants (`C0`–`C3`) from the `C1 + C3` directional inference (`C4` scheduled for Part 2), plus 3 operational rules. |
| **`06-dv-read-amplification`** | `results/v13_full32m_lomax_25ms/summary.json` + `access.jsonl.gz` | 6-stack `DV Payload Amplification` (`1.29×` Spark Iceberg `S3FileIO` vs. `63.9×` Spark Iceberg `S3A` vs. `76.2×` Spark Delta `S3A` `41.65 s` vs. `184.6×` DuckDB Delta `700` serial `GET 200`s `89.71 s`) and 10-second wire timeline proving `max_zero_gap = 0 s` and `26 ms` `0101.json` `GET 206` tail resume. |

---

## 2. Verification & Regeneration Commands

1. **Audit raw artifact integrity, fingerprints, oracles, and 4.07M HTTP log lines:**
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_artifacts.py --results-dir results --require-article-v1-pack
   # Expected: Summary: 18 OK | 0 WARN | 0 FAIL
   ```
2. **Verify all 35 quantitative claims directly from raw JSONs and `C3/access.jsonl.gz`:**
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python3 scripts/verify_article_claims.py --results-dir results
   # Expected: Summary verify_article_claims: 35 OK | 0 FAIL
   ```
   *(Pass `--article-pt <path>` and `--article-en <path>` to also validate formatted text anchors in the Markdown posts.)*
3. **Regenerate all 12 bilingual SVGs (`01`..`06` × `en`/`pt`) and Open Graph PNGs (`og-en.png`, `og-pt.png`):**
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_editorial_svgs.py --results-dir results --out-dir ./editorial_assets
   ```
