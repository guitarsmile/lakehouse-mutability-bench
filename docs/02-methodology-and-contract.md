# 02 — Methodology & Experimental Contract (`v1.3`)

**Project:** `lakehouse-mutability-bench`  
**Author:** Daniel Taborda Afonso  
**Frozen Contract:** `v1.3` (`code_sha256 = 1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`)

---

## 1. Hardware Isolation & Resource Allocation

All certified measurements execute inside a dedicated KVM virtual machine (`Debian 13`, `Linux 6.12.118+deb13-cloud-amd64`, `Docker 29.10.1`) on an **AMD Ryzen 7 9800X3D** host (8C/16T, `96 MB` L3 3D V-Cache, `59 GiB` RAM, dedicated EXT4 NVMe):

- **VM Configuration:** `8 vCPUs`, `16 GiB` RAM (`15 GiB` usable), `60 GiB` `qcow2` virtual disk pinned to `<driver name='qemu' type='qcow2' cache='none' io='native'/>` so guest `drop_caches` bypasses the host hypervisor page cache.

| Container | `cpuset` | `compose.yaml` `mem_limit` | Runtime Cgroup Limit (`docker update`)* | `ulimits.nofile` | Role |
|---|---:|---:|---:|---:|---|
| `bench-spark` (`Spark 4.0.5`) | `0-5` (`6` vCPUs) | `6144m` (`--driver-memory 4g`, `G1GC`) | `6144m` | default | Delta & Iceberg engine (never concurrent with `duckdb`) |
| `bench-duckdb` (`DuckDB 2.0.1`) | `0-5` (`6` vCPUs) | `6144m` (`SET memory_limit='5GB'`) | `12288m` (`SET memory_limit='5GB'`) | default | DuckLake engine + unified cold/warm reader |
| `bench-rustfs` (`RustFS 1.0.7`) | `6` (`1` vCPU) | `1536m` | `2560m` | `65536` | S3-compatible object store on internal `storage-net` |
| `bench-s3-proxy` (`nginx 1.27.5`) | `7` (`1` vCPU) | `256m` | `256m` | `65536` | L7 JSONL wire-tap proxy + `tc netem` injection |
| `bench-postgres` (`PG 17.12`) | `6-7` (`2` vCPUs) | `1536m` | `1536m` | default | DuckLake catalog/inlined storage + Iceberg JDBC catalog |

*\*Operational note (see `docs/03-engineering-lab-notes.md`, §6): to preserve the frozen `code_sha256` without editing `compose.yaml`, container cgroup ceilings on `bench-duckdb` and `bench-rustfs` were raised at runtime via `docker update` (`12 GiB` and `2.5 GiB`) to absorb unmanaged `libpq` overhead during `EXCEPT ALL` over `5.12M` inlined rows and RustFS object-index memory at `16,564` objects, while keeping DuckDB's internal `SET memory_limit = '5GB'` unchanged.*

---

## 2. Immutable Provenance, Cell Manifests, and Network Fail-Fast

- **Pinned Digests:** `5/5` container base images use `@sha256:` digests (`rustfs:1.0.7`, `nginx:1.27.5-alpine`, `postgres:17-alpine`, `apache/spark:4.0.5-python3`, `python:3.12-slim`) and `10/10` Maven JARs in `docker/spark.Dockerfile` are verified via `sha256sum -c`.
- **Immutable `--cell` Identity:** `resolve_cli_cell_config()` rejects CLI overrides of `scale`, `dist`, `netem`, `pg_netem`, `targets`, `init_only`, or `seed_offset` whenever `--cell` is used.
- **`run_fingerprint` (SHA-256):** binds `CONTRACT_VERSION`, `code_sha256`, `running_images_sha256` (inspected live via `docker inspect` across all 5 running containers), cell parameters, `SEED`, `TARGET_ROW_GROUP_BYTES`, `base_manifest_sha256`, and `input_manifest_sha256` (content SHA-256 of every input Parquet file). `--resume` verifies fingerprint compatibility before touching any dataset.
- **Network Calibration (`gate1_network.py`):** executes before target 1 and on every `--resume`, enforcing contractual RTT bounds (`S3`: `off [0,8]`, `15ms [12,21]`, `25ms [22,31]`, `30ms [27.5,38]` ms; `PG`: `off [0,2.5]`, `3ms [2.6,7.5]`, `5ms [4.5,11]` ms), a `16 MiB` SHA-256 round-trip probe (`1 PUT_OBJECT`, `1 GET`, `16,777,216 B`), and a 3-second `pg_idle_wal_control` baseline.

---

## 3. S3 Wire Accounting, Deletion-Vector Reconciliation, and PostgreSQL Inlining

- **Stratified S3 HTTP Parser (`bench/s3_accounting.py`):** classifies every proxy log entry into mutually exclusive categories (`PUT_OBJECT`, `COPY_OBJECT`, `MULTIPART_CTRL`, `DELETE_BATCH`, `POST_OTHER`, `LIST`, `GET`, `GET_BUCKET_META`, `HEAD`, `DELETE`, `OTHER`). `put_payload_bytes` and `put_bytes_by_ext` (`.parquet`, `.bin`, `.puffin`, `.json`, `.avro`, `other`) sum strictly successful `PUT_OBJECT` payloads (`status < 400`). Chronological `HEAD 404 → PUT 200` S3A existence probes are tracked in `head_404_pre_put_probe_count` and verified on raw `access.jsonl.gz` logs by `scripts/audit_artifacts.py`; orphan `HEAD 404` responses on data/delete files or any `5xx` fail acceptance.
- **Deletion-Vector Metrics (`bench/dv_utils.py`):**
  - **Iceberg v3:** validates `content_offset >= 0`, `content_size_in_bytes > 0`, `offset + size <= file_size_in_bytes`, zero range overlap within shared Puffin containers, and exact S3 object-size reconciliation.
  - **Iceberg v2:** reconciles position-delete Parquet files (`active_delete_blob_bytes == active_delete_physical_bytes`).
  - **Delta Lake DV:** decodes Z85 `u` descriptors (tested against the official Delta Protocol fixture), separating `active_delete_inline_bytes`, `active_delete_external_blob_bytes`, and `active_delete_physical_bytes` (`unresolved_delete_files == 0`).
  - **DuckLake 1.1:** deduplicates physical `.puffin` objects while explicitly publishing `active_delete_blob_bytes = None` (`active_delete_blob_bytes_available = False`).
- **PostgreSQL Inlining (`bench/pg_accounting.py`):** queries `ducklake_inlined_data_tables` and counts active rows (`WHERE _ducklake_end_snapshot IS NULL`) strictly on registered inlined data tables, enforcing both positive (`ducklake_inline > 0` pre-flush, `== 0` post-flush) and negative (`ducklake_puffin == 0`) controls.

---

## 4. Physical Parity Gate, Timers, Cold-Read Isolation, and Oracle Equivalence

- **`cp=0` Parity on `32M` Rows (`v13_full32m_init_parity`):** empirically calibrated `TARGET_ROW_GROUP_BYTES = 7,864,320` (`7.5 MiB`) yields `64` Zstd Parquet files (`1,567.7–1,577.7 MB`, `0.64%` spread) and `256–269` row groups across all 7 targets (`130,675` median rows/RG in Delta, `130,222` in Iceberg, `125,000` in DuckLake = **`1.045×` max/min ratio**, threshold `<= 1.15×`).
- **Write & Maintenance Timers:** `delta_cow` runs `VACUUM RETAIN 0 HOURS` every 5 commits with dedicated `cow_vacuum_s` and `cow_vacuum_s3` fields alongside pure DML (`batches[*].elapsed_s`). DuckLake records `cdc_load_s` (reading CDC batch Parquets from S3) and `dml_tx_s` (`BEGIN; DELETE; UPDATE; INSERT; COMMIT;`) separately inside its DML timer.
- **Layered Cold-Read Definition:** fresh DuckDB process per query (`1 process/query`) + guest `drop_caches` over `cache='none' io='native'` storage (`discovery_ms`, `attach_ms`, `cold_ms`, and `total_client_ms = discovery_ms + attach_ms + cold_ms` recorded separately; PostgreSQL `shared_buffers` remains warm). Warm reads (`warm_nocache` and `warm_cached`) execute 5 repetitions per query with per-repetition S3 windows (`warm_s3_reps`).
- **Mathematical Equivalence:** auxiliary 64-bit signature checks (`COUNT` + `3 SUMs` + 4×28-bit `MD5` block sums) at intermediate checkpoints plus full bidirectional **`EXCEPT ALL`** against the independent relational oracle at `cp=K` and `post_compact` on all `dryrun` and `full32m` runs.

---

## 5. Part 2 Extension Protocols (Cells 4–8 & Causal Microbenchmarks)

- **Cell 4 (`v13_full32m_uniform_25ms`):** completes the 4th `32M × 100`-commit quadrant (`uniform` under `25 ms` S3 RTT).
- **Cell 5 (`make cell5-100m`):** `100M` rows (`64` files, `~76 MB`/file), `10` commits of `200k` rows (`inlining_limit = 250,000`), comparing `cp=10` against `full32m` `cp=10`.
- **Cell 6 (`make cell6-sensitivity`):** 6-cell RTT grid `S3 ∈ {off, 15ms, 30ms} × PG ∈ {off, 5ms}` with OLS sensitivity regression (`bench/analyze_experiments.py --mode sensitivity`).
- **Cell 7 (`make cell7-tstar`):** independent clean horizons `T ∈ {10, 25, 50, 100}` evaluating amortized per-commit cost parameterized by query rate `R_q`. *Scheduled `v1.4` patch prior to running Cell 7:* `bench/compaction_tstar.py:75` (kept untouched in `v1.3` to preserve the frozen `code_sha256` of Part 1 artifacts) computes rectangular `horizon_t * rq * read_q2_s_at_t`; apply the trapezoidal `0.5` factor over `(read_q2_s_at_0 + read_q2_s_at_t) - read_q2_s_at_0` under `v1.4` before executing `make cell7-tstar`.
- **Cell 8 (`make cell8-replicates`):** 3 independent replicates (`seed_offset ∈ {1000, 2000, 3000}`) with balanced target ordering and container restarts between replicates.
- **Targeted Causal Microbenchmarks (`M1`–`M4`, `v1.4`):** (M1) `PUSHDOWN_FILTERS = 'none'` vs. `'all'` on pinned `delta_dv` `cp=100` (`duckdb/duckdb-delta#417`); (M2) minimal isolated reproduction of the ~85-second HTTP stream resume with `$http_range` logging across `RustFS` vs. static HTTP/MinIO; (M3) single-statement `DELETE` (`op IN ('D','U')`) in `ducklake_puffin` + `pgstattuple` on `ducklake_inline`; (M4) `fs.s3a.experimental.input.fadvise=random` and write-coalescing controls on `delta_dv`.

---

## 6. Threats to Validity

1. **Single-node OSS scope:** measurements apply to one `8 vCPU / 16 GiB` KVM node and the exact pinned OSS versions (`Delta 4.4.1`, `Iceberg 1.12.0`, `DuckLake 1.1`, `Spark 4.0.5`, `DuckDB 2.0.1`, `PostgreSQL 17.12`), excluding distributed multi-node clusters, multi-writer OCC contention, and proprietary runtimes (Databricks Photon, Snowflake).
2. **Controlled FIFO `tc netem` network:** isolates constant RTT sensitivity without modeling cloud `p99` tail jitter, TLS handshakes, or S3 `503 SlowDown` prefix throttling.
3. **Single trajectory (`n = 1`) and fixed target ordering in `full32m`:** large structural ratios (`7.06×`, `8.22×`, `10.87×`, `5.83×`, `184.6×` DV payload amplification, `86.7×` post-`REORG` recovery) exceed run-to-run variance (`~5–7%`), whereas fine margins require balanced replicates (Cell 8).
4. **Operational & construct boundaries:** `delta_cow` runs `VACUUM RETAIN 0 HOURS` every 5 commits (forfeiting time travel to stay within the `60 GiB` sandbox disk, whereas MoR/Inline targets retain all 100 snapshots); final `Q2` selectivity differs slightly between `uniform` (`11.80%`) and `lomax_recency` (`8.20%`) due to net `D > I`; `pg_wal_lsn_diff` measures global PostgreSQL instance WAL; and `C3` leaves `PG netem = off` (`ducklake_inline`'s net `+0.79%` combines `+29.6 s` S3 CDC batch loading with `-26.7 s` PostgreSQL transaction variance).
