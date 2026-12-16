# 04 — Official Phase 2 Results (`Contract v1.3`)

**Project:** `lakehouse-mutability-bench`  
**Author:** Daniel Taborda Afonso  
**Frozen Contract:** `v1.3`
- **`code_sha256` (`32` tracked files):** `1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`
- **`running_images_sha256` (`5` containers):** `27773314e7ee24cbc370e1ecbe090532d9a44abdf56fd0c3fd64606a1d55377e`
- **`base_manifest_sha256` (`32M` base dataset):** `d343cd23765755cedde21f67f97ec5481940408eccae8fa130224f334d6b79d8`
- **Calibrated Row Group:** `TARGET_ROW_GROUP_BYTES = 7,864,320` (`7.5 MiB`) / `TARGET_ROW_GROUP_ROWS = 125,000`
- **Unit Convention:** `MB = 10^6 B`, `GB = 10^9 B` (SI decimal); `MiB = 2^20 B` (IEC binary).

---

## 1. Certified Artifact Matrix (`Part 1` — `18 OK | 0 WARN | 0 FAIL`)

| Cell / Gate | Scale | Locality | S3 `netem` | PG `netem` | Status | Contract Suite & Artifact Path |
|---|---|---|---:|---:|---|---|
| **Cell 0 — Occupancy Sweep** | `full32m` (`32M`) | `uniform` (7) + `lomax_recency` (4) | `off` | `off` | Certified (`529.1 s`) | `13 passed` · `results/occupancy_sweep_32m_v13.json` |
| **Gate A — Uniform Dry-Run** | `dryrun` (`2M × 10`) | `uniform` | `off` | `off` | Certified (`24.1 m`) | `18 passed` · `results/v13_dryrun_uniform_0ms/` (`+access.jsonl.gz`) |
| **Control — Lomax Dry-Run `0 ms`** | `dryrun` (`2M × 10`) | `lomax_recency` | `off` | `off` | Certified (`23.4 m`) | `18 passed` · `results/v13_dryrun_lomax_0ms/` (`+access.jsonl.gz`) |
| **Gate B — Lomax Dry-Run `25 ms`** | `dryrun` (`2M × 10`) | `lomax_recency` | `25ms` | `off` | Certified (`36.2 m`) | `18 passed` (`20` cross-gate) · `results/v13_dryrun_lomax_25ms/` (`+access.jsonl.gz`) |
| **Gate C — `32M` `cp=0` Parity** | `full32m` (`32M`) | `uniform` | `off` | `off` | Certified (`761.9 s`) | `17 passed` · `results/v13_full32m_init_parity/summary.json` |
| **Cell 1 — Uniform `0 ms`** | `full32m` (`32M × 100`) | `uniform` | `off` | `off` | Certified (`7.26 h`) | `18 passed` · `results/v13_full32m_uniform_0ms/` (`+oracle.json`) |
| **Cell 2 — Lomax `0 ms`** | `full32m` (`32M × 100`) | `lomax_recency` | `off` | `off` | Certified (`3.57 h`) | `18 passed` · `results/v13_full32m_lomax_0ms/` (`+oracle.json`) |
| **Cell 3 — Lomax `25 ms`** | `full32m` (`32M × 100`) | `lomax_recency` | `25ms` | `off` | Certified (`9.50 h`) | `18 passed` · `results/v13_full32m_lomax_25ms/` (`+access.jsonl.gz`, `3.66M` lines) |
| **Cells 4–8 (`uniform_25ms`, `100M`, `S3×PG`, `T*`, replicates)** | `full32m` / `100M` / `dryrun` | Both | `0–30ms` | `0–5ms` | Part 2 protocols | Implemented in `bench/` and `Makefile` |

---

## 2. Gate C (`v13_full32m_init_parity`) & Paired `2M × 10` Dry-Runs

### 2.1 `cp=0` Physical Parity Across All 7 Targets on `32M` Rows
| Target | Active Files | Live Bytes (`ZSTD`) | Row Groups | Median Rows/RG | Verified Codec |
|---|---:|---:|---:|---:|---|
| `delta_cow` | `64` | `1,567.98 MB` | `269` | `130,675` | `ZSTD` |
| `delta_dv` | `64` | `1,567.98 MB` | `269` | `130,675` | `ZSTD` |
| `iceberg_v2_mor` | `64` | `1,567.73 MB` | `269` | `130,222` | `ZSTD` |
| `iceberg_v3_dv` | `64` | `1,567.73 MB` | `269` | `130,222` | `ZSTD` |
| `iceberg_v3_s3a` | `64` | `1,567.73 MB` | `269` | `130,222` | `ZSTD` |
| `ducklake_puffin` | `64` | `1,577.73 MB` | `256` | `125,000` | `ZSTD` |
| `ducklake_inline` | `64` | `1,577.73 MB` | `256` | `125,000` | `ZSTD` |

### 2.2 Paired `2M × 10`-Commit Dry-Runs (`0 ms` vs. `25 ms`)
| Target | `uniform_0ms` DML+VAC (`PUT` / reqs / Q2`@10`) | `lomax_0ms` DML+VAC (`PUT` / reqs / Q2`@10`) | `lomax_25ms` DML+VAC (`PUT` / reqs / Q2`@10`) | `25ms / 0ms` (`lomax` `2M`) |
|---|---:|---:|---:|---:|
| **`delta_cow`** | `67.3 s` (`998.5 MB` / `2,465` / `124 ms`) | `48.9 s` (`139.5 MB` / `3,133` / `121 ms`) | `91.5 s` (`139.5 MB` / `3,133` / `574 ms`) | `1.87×` |
| **`delta_dv`** | `41.9 s` (`6.4 MB` / `7,478` / `120 ms`) | `36.9 s` (`5.5 MB` / `4,042` / `109 ms`) | `80.1 s` (`5.5 MB` / `4,042` / `896 ms`) | `2.17×` |
| **`iceberg_v2_mor`** | `17.1 s` (`5.8 MB` / `1,387` / `86 ms`) | `14.1 s` (`5.3 MB` / `1,025` / `89 ms`) | `27.1 s` (`5.3 MB` / `1,023` / `587 ms`) | `1.93×` |
| **`iceberg_v3_dv`** | `13.3 s` (`6.1 MB` / `1,218` / `92 ms`) | `12.8 s` (`5.2 MB` / `986` / `91 ms`) | `23.4 s` (`5.2 MB` / `986` / `616 ms`) | `1.83×` |
| **`iceberg_v3_s3a`** | `13.9 s` (`6.1 MB` / `1,988` / `94 ms`) | `13.2 s` (`5.2 MB` / `1,507` / `90 ms`) | `29.3 s` (`5.2 MB` / `1,507` / `614 ms`) | `2.22×` |
| **`ducklake_puffin`** | `8.1 s` (`13.0 MB` / `1,768` / `139 ms`) | `4.5 s` (`8.7 MB` / `859` / `159 ms`) | `18.7 s` (`8.7 MB` / `859` / `338 ms`) | `4.21×` |
| **`ducklake_inline`** | `1.8 s` (`0.0 MB` / `116` / `170 ms`) | `1.6 s` (`0.0 MB` / `36` / `141 ms`) | `3.2 s` (`0.0 MB` / `36` / `270 ms`) | `2.06×` |

---

## 3. Cell 0 — `32M` Single-Commit Occupancy Sweep (`occupancy_sweep_32m_v13.json`)

Across all `11/11` points, `rows_updated == rows_requested` and `files_rewritten == deterministic_files_hit_on_real_bounds`. At `p = 0.2%` (`64,000` updated rows), switching from `uniform` to `lomax_recency` cuts rewritten bytes from `1,648,827,547 B` (`64/64` files) to `233,534,085 B` (`9/64` files) = **`7.0603×` (`7.06×` rounded)**:

| Locality | Churn `p` | Mutated Rows | Hits in Newest `50k` | Files Rewritten (`det`) | Monte Carlo (Real Bounds) | S3 `put_payload` | Row Write Amplification |
|---|---:|---:|---:|---:|---:|---:|---:|
| `uniform` | `0.0002%` | `64` | `0` | **`41/64`** (`41`) | `63.5% ± 2.44 f` | `1,052.9 MB` | `319,324.2×` |
| `uniform` | `0.0005%` | `160` | `0` | **`57/64`** (`57`) | `91.9% ± 1.92 f` | `1,466.6 MB` | `177,922.2×` |
| `uniform` | `0.0010%` | `320` | `0` | **`63/64`** (`63`) | `99.3% ± 0.63 f` | `1,622.7 MB` | `98,433.4×` |
| `uniform` | `0.0020%` | `640` | `1` | **`64/64`** (`64`) | `100.0% ± 0.04 f` | `1,648.6 MB` | `50,000.0×` |
| `uniform` | `0.0050%` | `1,600` | `2` | **`64/64`** (`64`) | `100.0% ± 0.00 f` | `1,648.7 MB` | `20,000.0×` |
| `uniform` | `0.0200%` | `6,400` | `11` | **`64/64`** (`64`) | `100.0% ± 0.00 f` | `1,648.6 MB` | `5,000.0×` |
| `uniform` | `0.2000%` | `64,000` | `95` | **`64/64`** (`64`) | `100.0% ± 0.00 f` | **`1,648.8 MB`** | `500.0×` |
| `lomax_recency` | `0.0005%` | `160` | `38` | **`7/64`** (`7`) | `10.1% ± 0.95 f` | `182.0 MB` | `22,000.1×` |
| `lomax_recency` | `0.0020%` | `640` | `134` | **`8/64`** (`8`) | `12.4% ± 0.51 f` | `205.4 MB` | `6,207.1×` |
| `lomax_recency` | `0.0200%` | `6,400` | `1,359` | **`9/64`** (`9`) | `13.5% ± 0.48 f` | `233.6 MB` | `705.5×` |
| `lomax_recency` | `0.2000%` | `64,000` | `12,483` | **`9/64`** (`9`) | `14.1% ± 0.00 f` | **`233.5 MB`** | `70.6×` |

---

## 4. Cell 1 — `v13_full32m_uniform_0ms` (`32M × 100` Commits, `uniform`, `0 ms`)

### 4.1 DML, Stratified S3 `PUT`, PostgreSQL WAL, and Compaction
| Target | Target Wall | DML+VAC (`pure / VAC`) | S3 `put_payload` (`Parquet` / `DV` / `meta+.other`) | S3 DML Reqs | PG WAL (`live rows / inlined table`) | Active DVs `@100` (`blob / phys`) | S3 Stock `@100` (objs) | Compaction (`PUT` → files) |
|---|---:|---:|---|---:|---|---|---:|---|
| **`delta_cow`** | `192.4 m` | `10,072.3 s` (`9,498.3 / 574.1`, `19,676` VAC reqs) | **`164,798.2 MB`** (`164,787.7 / 0.0 / 10.5`) | `179,173` | `0.0 MB` (`0`) | `0` (`0 / 0`) | `1,655.5 MB` (`281`) | `0.9 s` (`0.0 MB` → `64f`) |
| **`delta_dv`** | `53.3 m` | `1,441.9 s` | **`741.4 MB`** (`293.7 / 370.8 / 76.9`) | **`1,461,735`** | `0.0 MB` (`0`) | `757` (`5.08 MB / 5.09 MB / 3f`) | `2,309.4 MB` (`1,227`) | `28.8 s` (`1,567.3 MB` → `80f`) |
| **`iceberg_v2_mor`** | `43.4 m` | `977.7 s` | **`651.9 MB`** (`640.4 / 0.0 / 11.5`) | `110,584` | `0.1 MB` (`0`) | `163` (`6.67 MB / 6.67 MB / 163f`) | `2,219.7 MB` (`12,017`) | `21.7 s` (`1,571.8 MB` → `59f`) |
| **`iceberg_v3_dv`** | `38.1 m` | `724.6 s` | **`681.3 MB`** (`300.9 / 368.8 / 11.5`) | `111,439` | `0.1 MB` (`0`) | `163` (`4.82 MB / 4.88 MB / 1f`) | `2,249.0 MB` (`767`) | `17.4 s` (`1,613.2 MB` → `59f`) |
| **`iceberg_v3_s3a`** | `37.1 m` | `875.2 s` | **`681.4 MB`** (`300.9 / 368.9 / 11.6`) | `165,655` | `0.1 MB` (`0`) | `163` (`4.82 MB / 4.88 MB / 1f`) | `2,249.1 MB` (`767`) | `22.5 s` (`1,613.2 MB` → `59f`) |
| **`ducklake_puffin`** | `44.0 m` | `1,781.6 s` | **`31,029.3 MB`** (`287.6 / 30,741.7 / 0.0`) | `115,914` | `10.7 MB` (`0`) | `262` (`N/A / 375.33 MB / 262f`) | **`17,246.2 MB`** (`16,564`; `15,380.8 MB` `.puffin`) | `24.3 s` (`1,931.3 MB` → `54f`) |
| **`ducklake_inline`** | `27.4 m` | **`525.2 s`** | **`0.0 MB`** (`0 / 0 / 0`) | `2,420` | **`5,124.6 MB`** (`4,682,751 / 1,189.3 MB`) | `0` (`N/A / 0`) | `1,577.7 MB` (`64`) | **`80.5 s`** (`2,535.1 MB` → `50f`) |

---

## 5. Cell 2 — `v13_full32m_lomax_0ms` (`32M × 100` Commits, `lomax_recency`, `0 ms`)

### 5.1 DML, Stratified S3 `PUT`, PostgreSQL WAL, and Compaction
| Target | Target Wall | DML+VAC (`pure / VAC`) | S3 `put_payload` (`Parquet` / `DV` / `meta+.other`) | S3 DML Reqs | PG WAL (`live rows / inlined table`) | Active DVs `@100` (`blob / phys`) | S3 Stock `@100` (objs) | Compaction (`PUT` → files) |
|---|---:|---:|---|---:|---|---|---:|---|
| **`delta_cow`** | `38.5 m` | `1,225.4 s` (`1,075.5 / 149.8`, `3,572` VAC reqs) | **`21,600.9 MB`** (`21,598.8 / 0.0 / 2.1`) | `87,890` | `0.0 MB` (`0`) | `0` (`0 / 0`) | `1,550.4 MB` (`282`) | `0.9 s` (`0.0 MB` → `65f`) |
| **`delta_dv`** | `37.1 m` | `934.4 s` | **`642.3 MB`** (`277.5 / 297.8 / 67.0`) | **`1,248,596`** | `0.0 MB` (`0`) | `703` (`5.82 MB / 7.45 MB / 4f`) | `2,210.3 MB` (`1,178`) | `9.1 s` (`218.3 MB` → `79f`) |
| **`iceberg_v2_mor`** | `24.1 m` | `716.4 s` | **`602.4 MB`** (`591.3 / 0.0 / 11.1`) | `93,053` | `0.0 MB` (`0`) | `109` (`6.31 MB / 6.31 MB / 109f`) | `2,170.2 MB` (`6,523`) | `4.9 s` (`221.2 MB` → `70f`) |
| **`iceberg_v3_dv`** | `26.0 m` | `646.7 s` | **`373.0 MB`** (`282.5 / 79.2 / 11.3`) | `93,481` | `0.1 MB` (`0`) | `109` (`1.20 MB / 1.23 MB / 1f`) | `1,940.7 MB` (`767`) | `5.1 s` (`227.4 MB` → `71f`) |
| **`iceberg_v3_s3a`** | `27.2 m` | `668.4 s` | **`373.2 MB`** (`282.6 / 79.3 / 11.3`) | `130,322` | `0.1 MB` (`0`) | `109` (`1.20 MB / 1.23 MB / 1f`) | `1,940.9 MB` (`767`) | `6.4 s` (`227.4 MB` → `71f`) |
| **`ducklake_puffin`** | `41.6 m` | `1,462.7 s` | **`7,437.9 MB`** (`290.5 / 7,147.5 / 0.0`) | `66,049` | `6.5 MB` (`0`) | `160` (`N/A / 93.48 MB / 160f`) | `5,533.8 MB` (`9,195`) | `5.6 s` (`280.7 MB` → `62f`) |
| **`ducklake_inline`** | `19.8 m` | **`375.3 s`** | **`0.0 MB`** (`0 / 0 / 0`) | `758` | **`6,937.3 MB`** (`970,076 / 1,266.4 MB`) | `0` (`N/A / 0`) | `1,577.7 MB` (`64`) | **`49.4 s`** (`603.7 MB` → `62f`) |

---

## 6. Cell 3 — `v13_full32m_lomax_25ms` (`32M × 100` Commits, `lomax_recency`, `S3 = 25 ms`, `PG = off`)

### 6.1 DML, Stratified S3 `PUT`, PostgreSQL WAL, and Compaction
| Target | Target Wall | DML+VAC (`pure / VAC`) | S3 `put_payload` (`Parquet` / `DV` / `meta+.other`) | S3 DML Reqs | PG WAL (`live rows / inlined table`) | Active DVs `@100` (`blob / phys`) | S3 Stock `@100` (objs) | Compaction (`PUT` → files) |
|---|---:|---:|---|---:|---|---|---:|---|
| **`delta_cow`** | `49.5 m` | `1,742.1 s` (`1,535.1 / 207.0`, `3,572` VAC reqs) | **`21,600.9 MB`** (`21,598.8 / 0.0 / 2.1`) | `87,890` | `0.0 MB` (`0`) | `0` (`0 / 0`) | `1,550.4 MB` (`282`) | `1.0 s` (`0.0 MB` → `65f`) |
| **`delta_dv`** | `318.4 m` | **`10,160.0 s`** | **`642.3 MB`** (`277.5 / 297.8 / 67.0`) | **`1,248,594`** | `0.0 MB` (`0`) | `703` (`5.82 MB / 7.44 MB / 4f`) | `2,210.3 MB` (`1,178`) | **`49.3 s`** (`218.2 MB` → `79f`) |
| **`iceberg_v2_mor`** | `43.9 m` | `1,419.9 s` | **`602.5 MB`** (`591.4 / 0.0 / 11.1`) | `93,056` | `0.1 MB` (`0`) | `109` (`6.31 MB / 6.31 MB / 109f`) | `2,170.3 MB` (`6,523`) | `19.4 s` (`227.6 MB` → `70f`) |
| **`iceberg_v3_dv`** | `36.8 m` | **`1,110.6 s`** | **`373.0 MB`** (`282.5 / 79.2 / 11.3`) | `93,684` | `0.1 MB` (`0`) | `109` (`1.20 MB / 1.23 MB / 1f`) | `1,940.8 MB` (`767`) | **`12.1 s`** (`227.4 MB` → `71f`) |
| **`iceberg_v3_s3a`** | `44.3 m` | `1,457.7 s` | **`373.2 MB`** (`282.6 / 79.3 / 11.3`) | `130,196` | `0.1 MB` (`0`) | `109` (`1.20 MB / 1.23 MB / 1f`) | `1,940.9 MB` (`767`) | `14.8 s` (`227.5 MB` → `71f`) |
| **`ducklake_puffin`** | `52.8 m` | `2,349.2 s` | **`7,433.9 MB`** (`290.5 / 7,143.4 / 0.0`) | `66,049` | `7.5 MB` (`0`) | `160` (`N/A / 93.47 MB / 160f`) | `5,531.8 MB` (`9,195`) | `11.6 s` (`282.8 MB` → `57f`) |
| **`ducklake_inline`** | `24.2 m` | **`378.2 s`** | **`0.0 MB`** (`0 / 0 / 0`) | `758` | **`6,140.7 MB`** (`970,076 / 1,260.7 MB`) | `0` (`N/A / 0`) | `1,577.7 MB` (`64`) | **`62.6 s`** (`605.3 MB` → `57f`) |

### 6.2 DuckDB `2.0.1` Read Latencies in Cell 3 (`cp=0 / cp=100 / post_compact`, `total_client_ms`)
| Target | Cold Q1 (`0 / 100 / pc`) | Cold Q2 (`0 / 100 / pc`) | Cold Q3 (`0 / 100 / pc`) | Warm Pinned Q3 `@100` (`nocache / cached`) | `EXCEPT ALL` (`@100 / pc`) |
|---|---:|---:|---:|---:|---|
| `delta_cow` | `750 / 819 / 830 ms` | `672 / 861 / 812 ms` | `1,149 / 1,339 / 1,300 ms` | `794 / 162 ms` | `True / True` |
| `delta_dv` | `668 / 90,345 / 1,232 ms` | `626 / 89,708 / 1,035 ms` | `1,149 / 88,518 / 1,555 ms` | `2,547 / 722 ms` | `True / True` |
| `iceberg_v2_mor` | `446 / 1,200 / 653 ms` | `542 / 1,261 / 736 ms` | `1,027 / 1,594 / 1,132 ms` | `1,238 / 131 ms` | `True / True` |
| `iceberg_v3_dv` | `467 / 1,279 / 615 ms` | `520 / 1,408 / 658 ms` | `1,015 / 1,795 / 1,096 ms` | `1,363 / 169 ms` | `True / True` |
| `iceberg_v3_s3a` | `447 / 1,282 / 1,057 ms` | `544 / 1,378 / 869 ms` | `1,022 / 1,711 / 1,110 ms` | `1,370 / 172 ms` | `True / True` |
| `ducklake_puffin` | `405 / 1,353 / 442 ms` | `433 / 4,022 / 380 ms` | `911 / 4,322 / 904 ms` | `3,917 / 3,176 ms` | `True / True` |
| `ducklake_inline` | `307 / 2,017 / 1,970 ms` | `373 / 2,709 / 1,343 ms` | `916 / 3,364 / 1,897 ms` | `1,773 / 1,331 ms` | `True / True` |

---

## 7. Wire-Log Forensics on `C3` (`3,659,244` Raw HTTP Lines)

1. **Cross-Engine `DV Read Amplification` (`C3 cp=100`, Cold `Q2`, `25 ms`):**
   - `Spark 4.0.5 + S3FileIO · Iceberg v3` (`109 DVs / 1 Puffin`, `1.23 MB`): `115` bounded `GET 206`, **`1.58 MB` (`1.29×` Payload Amp)**, `Q2 = 4.58 s`.
   - `DuckDB 2.0.1 + httpfs · Iceberg v3`: `318` short parallel `GET 206`, **`4.83 MB` (`3.92×` Payload Amp)**, **`Q2 = 1.41 s`**.
   - `DuckDB 2.0.1 + httpfs · DuckLake Puffin` (`160 DVs / 160 Puffins`, `93.47 MB`): `157` `GET 206`, **`90.27 MB` (`0.97×` Payload Amp, `1.00×` Req Amp)**, `Q2 = 4.02 s`.
   - `Spark 4.0.5 + Hadoop S3A · Iceberg v3`: `115` `GET 206` (`offset → EOF`) + `115` `HEAD`, **`78.60 MB` (`63.9×` Payload Amp — `49.7×` more DV bytes than `S3FileIO`)**, `Q2 = 4.74 s`.
   - `Spark 4.0.5 + Hadoop S3A · Delta DV` (`703 DVs / 4 .bin`, `7.44 MB`, `764` active Parquets): `700` `GET 206` (`offset → EOF`) + `700` `HEAD`, **`567.18 MB` (`76.2×` Payload Amp)**, **`Q2 = 41.65 s` (`18.0×` slower than Spark `delta_cow` `2.31 s`; `Q1 = 89.00 s`, `1,134.7 MB`)**.
   - `DuckDB 2.0.1 + delta-kernel · Delta DV`: **`700` serial full-container `GET 200`s** (`p50 = 127 ms`), **`1,374.05 MB` (`184.6×` Payload Amp)**, **`Q2 = 89.71 s`** (`1,379.09 MB` = `185.3×` on `Q1`).
2. **DML Request Anatomy (`delta_dv` & `iceberg_v3_s3a`):** out of `delta_dv`'s `1,248,594` DML requests (`195.09 reqs / 1k mutations`, effective concurrency `3.81×`), only `1,118` (`0.09%`) are `PUT`s (`710` `.parquet` → `764` active files vs. Iceberg's `100` `.parquet` `PUT`s → `164` active files); `99.9%` are `MERGE` `GET`/`HEAD` reads. In `iceberg_v3_s3a`, `98.4%` of the `+36,512` extra DML calls over `S3FileIO` are `+35,928 HEAD` and `+701 LIST`.
3. **Three-Layer `ducklake_puffin` Amplification:** (i) `~2.0×` (`2.00×` in C1, `1.95×` in C2/C3) intra-batch rewrite-and-delete from running `DELETE` + `UPDATE` as two statements (`17,056 PUT` + `8,251 DELETE .puffin` in C3 → `30.74 GB` written vs. `15.38 GB` stored in C1; `7.14 GB` vs. `3.66 GB` in C3); (ii) `~40×` historical snapshot retention; and (iii) `O(K)` multi-snapshot per-file growth (up to `6.58 MB` at batch 100, `375.3 MB` active in C1).
4. **PostgreSQL Logical History & Sub-Timer Split in `ducklake_inline`:** `ducklake_inlined_data_1_1` holds `5,120,000` total row versions in C1, C2, and C3 (`232–247 B/version`). In C2/C3, `4,149,924` versions (`81.1%`) are closed logically, leaving `970,076` live rows (`5.28×` logical snapshot history = `~94%` of `1,300–1,305 B/live row`), generating `1.66–2.07 GB` of additional compaction WAL and retaining **`1.26 GB` allocated on disk with `0` live rows post-flush** until `VACUUM FULL`. Between C2 and C3, the `+0.79%` net DML change combines **`+29.64 s` in `cdc_load_s`** (`4.59 → 34.23 s`) with **`-26.65 s` in `dml_tx_s`** (`370.68 → 344.03 s`).
5. **Post-`REORG` Physical Object Retention (LGPD/GDPR):** in `C3 delta_dv`, after `REORG APPLY (PURGE)` (`49.3 s`, `218.2 MB` rewritten), S3 retains **`713` unreferenced historical `.parquet` files (`521.28 MB` = `792` total of `2,063.5 MB` minus `79` active of `1,542.3 MB`) physically holding deleted rows**, alongside `198` `.bin` bitmaps (`297.80 MB`), until `VACUUM` runs.
