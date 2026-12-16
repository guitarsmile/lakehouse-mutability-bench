# 01 — Theoretical Foundations & Related Work: The Physics of Lakehouse Mutability

**Project:** `lakehouse-mutability-bench`  
**Author:** Daniel Taborda Afonso  
**Experimental Contract:** `v1.3` (`code_sha256 = 1f90cb8dba7b5a6f21b7d0d03c54630c7c6a7fb60c180a143219402448837d5f`)

---

## 1. Physical Constraints of Mutable Tables on Immutable Object Storage

Classical relational database engines operate over **mutable block storage** (NVMe, EBS) with page-level updates. Modern **Lakehouse** table formats replace tightly coupled block devices with **distributed object storage** (S3, ADLS Gen2, GCS) holding **columnar Apache Parquet files**, introducing three fundamental physical constraints:

1. **Object immutability (no in-place partial write):** although object-storage HTTP APIs support partial random reads via byte ranges (`HTTP Range`, `206 Partial Content`, RFC 9110 §14), objects are immutable on write — there is no *in-place* byte overwrite. Mutating even a single row inside a Parquet object requires uploading (`PUT`) an entire replacement object or writing a separate positional tombstone object.
2. **Block-encoded columnar compression (Parquet):** data is structured into *Row Groups → Column Chunks → Pages* using dictionary encoding, RLE, and block compression (`Zstd`/`Snappy`), requiring decompression and re-encoding to physically purge intermediate rows.
3. **HTTP round-trip latency and per-request pricing:** cloud object-storage calls incur typical `15–40 ms` round-trip times and per-request API charges (e.g., AWS S3 Standard `us-east-1`: `$0.005 / 1,000` for `PUT`, `COPY`, `POST` except `DeleteObjects`, and `LIST`/`ListParts`; `$0.0004 / 1,000` for `GET`/`HEAD`; `$0.00` for `DELETE`, `DeleteObjects`, and `5xx` responses). Part 1 evaluates the paired S3 latency counterfactual (`0 ms` vs. `25 ms` with `PG netem = off`), while Part 2 (`Cell 6`, `bench/analyze_experiments.py`) extends this to a 2D `0 / 15 / 30 ms` S3 × `0 / 5 ms` PostgreSQL grid fitted via OLS (`T ~ b0 + b_s3·RTT_s3 + b_pg·RTT_pg + b_int·(RTT_s3·RTT_pg)`).

---

## 2. The RUM Conjecture & Conceptual Lineage of Merge-on-Read

In 2016, Harvard's DASlab formulated the **RUM Conjecture** (Athanassoulis et al., EDBT 2016): access methods trade off **Read Overhead (R)**, **Update Overhead (U)**, and **Memory/Space Overhead (M)** — optimizing any two pushes the remaining cost onto the third.

While LSM-trees (O'Neil et al., 1996) provide the standard mental model for **amortized background compaction**, Merge-on-Read Lakehouses descend directly from two older database designs:

1. **Differential Files** (Severance & Lohman, *ACM TODS*, 1976): separating an immutable read-optimized *main file* from an append-only differential structure reconciled on read and periodically reorganized.
2. **Positional Delta Trees — PDTs** (Héman, Nes, Zukowski, & Boncz, *ACM SIGMOD*, 2010): representing positional updates/deletes over immutable compressed columnar blocks via row-position structures applied during vectorized scans.

| Physical Strategy | Axes Optimized | Where the RUM Bill Lands | Conceptual Lineage |
|---|---|---|---|
| **Copy-on-Write (CoW)** | **R** (clean reads) & **M** (post-`VACUUM`, zero sidecars) | **U** (write amplification rewriting touched Parquets + `VACUUM` overhead) | Shadow paging / immutable partition rewrite |
| **Merge-on-Read (MoR) — Position Deletes / DVs** | **U** (writes delta files + compact positional bitmaps/lists) | **R** (fetching/applying tombstones + skipping dead rows) & **M** (dead rows + sidecars) | Differential Files (1976) + Positional Delta Trees (2010) |
| **Compaction (`OPTIMIZE` / `REORG PURGE` / `rewrite_data_files`)** | Converts recurring **R + M** debt into a bounded **U** burst | Compute + `PUT` bytes + historical file retention until snapshot expiration | Optimum reorganization (Shneiderman, 1973) |

---

## 3. Block Occupancy Theory: Cárdenas (1975), Yao (1977), and Christodoulakis (1983, 1984)

Consider a table of `N` rows partitioned across `F` equal Parquet files of `k = N / F` rows each, and a CDC batch mutating `m = p · N` distinct rows:

- **Cárdenas (1975) — sampling with replacement:** `P(file hit) = 1 - (1 - 1/F)^m`.
- **Independent Bernoulli selection (`p = m / N`):** `P(file hit) = 1 - (1 - p)^k`. Both converge to the Poisson occupancy approximation `1 - exp(-m / F) = 1 - exp(-p · k)` when `p << 1` and `N >> k`.
- **Yao (1977) — exact hypergeometric expectation without replacement:**
  ```text
  p_0       = C(N - k, m) / C(N, m)
  E[files]  = F * (1 - p_0)
  ```
- **Exact variance via indicator covariance (non-positive covariance):** because the sample has fixed size `m` without replacement, file-hit indicators `I_f` satisfy `Cov(I_f, I_g) <= 0`:
  ```text
  p_00          = C(N - 2k, m) / C(N, m)
  Cov(I_f, I_g) = p_00 - p_0^2  <=  0
  Var(Sum I_f)  = F * (1 - p_0) * p_0 + F * (F - 1) * Cov(I_f, I_g)
  ```
  (Boundary cases `m = 0`, `m = 1`, and `m > N - k` yield `Var = 0` analytically in `bench/sampling.py`.)

#### Exact Yao (1977) Predictions for `N = 32,000,000`, `F = 64`, `k = 500,000`

| Churn Fraction (`p`) | Mutated Rows (`m`) | Exact `E[files]` | Expected Fraction | Exact Std. Dev. (`σ`) | Theoretical Row Amplification |
|---:|---:|---:|---:|---:|---:|
| `0.0002%` (`2e-6`) | `64` | `40.64` | `63.50%` | `±2.50` files | `~317,500×` |
| `0.0005%` (`5e-6`) | `160` | `58.85` | `91.95%` | `±1.92` files | `~183,900×` |
| `0.0010%` (`1e-5`) | `320` | `63.59` | `99.35%` | `±0.63` files | `~99,350×` |
| `0.0020%` (`2e-5`) | `640` | `64.00` | `100.00%` | `±0.05` files | `~50,000×` |
| `0.0100%` (`1e-4`) | `3,200` | `64.00` | `100.00%` | `±0.00` files | `~10,000×` |
| `0.2000%` (`2e-3`) | `64,000` | `64.00` | `100.00%` | `±0.00` files | `~500×` |

### Non-Uniform Spatial Locality (`lomax_recency`) & Real File Boundaries
**Christodoulakis (*ACM SIGMOD*, 1983; *ACM TODS*, 1984)** proved that uniformity assumptions systematically overestimate block accesses under skewed distributions. We model recency-skewed transactional mutations via a **truncated Lomax distribution over record age (`lomax_recency`, `α = 1.6`)** anchored on the newest `12.5%` of keys.

In `occupancy_sweep.py`, two complementary validations are computed against the actual `(lo, hi)` min/max `order_id` boundaries written by Spark's `repartitionByRange`:
1. **Deterministic realization reconciliation (`count_deterministic_files_hit`):** maps the exact sampled keys onto the observed snapshot boundaries, verifying `files_rewritten == deterministic_files_hit_on_real_bounds` (`11/11` points).
2. **Monte Carlo distribution (`simulate_files_hit_on_bounds`):** simulates independent seeds across those real boundaries to obtain mean, standard deviation, and `p05–p95` bands (explaining why slight sampling variance in `repartitionByRange` pushes the 12.5% hot window from 8 ideal files into a **9th file**).

---

## 4. Tombstone Encodings, Container Framing, and Physical Deletion (LGPD/GDPR)

1. **Position-Delete Parquets (Iceberg v2):** `(file_path, pos)` Parquet files tracked in delete manifests until `rewrite_data_files`.
2. **64-bit Roaring Bitmaps (Delta Lake `.bin`, Iceberg v3 `.puffin`, DuckLake 1.1 `.puffin`):**
   - Partition 64-bit row positions into `2^16 = 65,536`-entry chunks (Array, 8 KiB Bitmap, or Run containers).
   - **Bitmap portability vs. container framing:** Delta Lake and Apache Iceberg v3 both serialize the portable 64-bit `Roaring64Bitmap` format, but their **outer container framing differs** — Delta packs length + magic + bitmap + CRC32 slices inside `.bin` objects addressed by `(offset, sizeInBytes)` in `_delta_log`, whereas Iceberg v3 wraps `deletion-vector-v1` blobs inside a **Puffin** file carrying a JSON footer. Metrics therefore separate logical blob bytes (`active_delete_blob_bytes`) from distinct physical container bytes (`active_delete_physical_bytes`).
   - **DuckLake 1.1 observability boundary:** `ducklake_list_files` exposes the physical `.puffin` file size (which can retain multi-snapshot deletes) without per-blob `content_size_in_bytes`; Contract `v1.3` records `active_delete_blob_bytes = None` rather than conflating container bytes with live blob bytes.
3. **Regulatory Physical Erasure (Lethe — Sarkar et al., *ACM SIGMOD*, 2020):** logical deletion via bitmaps leaves deleted personal data physically intact inside historical Parquet files until data rewrite (`REORG APPLY (PURGE)` / `rewrite_data_files`) **followed by** unreferenced object garbage collection (`VACUUM` in Delta; `expire_snapshots` + periodic `remove_orphan_files` in Iceberg), plus downstream object-versioning/backup expiration (*Delete Persistence Latency*).

---

## 5. Related Empirical Work & Scope Contribution

| Work | Authors / Venue | Year | Primary Scope | Relationship to This Benchmark |
|---|---|---:|---|---|
| **Block Access & Skew** | Cárdenas (CACM), Yao (CACM), Christodoulakis (SIGMOD/TODS) | 1975–1984 | Exact block-hit expectations and non-uniform access bounds. | Analytical foundation tested against Parquet/S3 CoW rewrites and real range-partition bounds. |
| **Differential & Columnar Updates** | Shneiderman (CACM), Severance & Lohman (TODS), Héman et al. (SIGMOD), RUM (EDBT), Lethe (SIGMOD) | 1973–2020 | Reorganization `T*`, differential files, PDTs, RUM trade-offs, physical delete latency. | Theoretical framework for MoR read debt, maintenance cost, and post-purge retention. |
| **LHBench** | Jain et al. (*CIDR*) | 2023 | Delta, Iceberg, and Hudi mutation benchmarks on EMR. | Predates Delta 4.4 DVs, Iceberg v3 Puffin DVs, and DuckLake 1.1. |
| **LST-Bench** | Camacho-Rodríguez et al. (*ACM SIGMOD*) | 2024 | End-to-end Lakehouse benchmark framework covering workload and maintenance. | Predates Iceberg v3 DVs and DuckLake 1.1; does not combine L7 HTTP wire-tap stratification with PostgreSQL WAL accounting. |
| **Table Format Comparisons** | Jack Vanlightly | 2024 | Formal architectural & consistency taxonomy (*Log of Snapshots* vs. *Log of Deltas*). | Architectural model rather than empirical wire/WAL measurement. |
| **Iceberg v3 DVs on EMR** | AWS EMR Engineering Blog | 2025 | Empirical comparison of Iceberg v3 DVs vs. v2 position deletes. | Scoped to Iceberg on EMR without Delta 4.4, DuckLake 1.1, or connector control. |
| **Stream Writes in Lakehouses** | V. Schmidt (MSc Thesis, Radboud Univ.) | 2026 | Streaming write evaluation comparing DuckLake (inlining) and Iceberg. | Focused on streaming ingestion rather than spatial locality (`uniform` vs. `lomax_recency`) × RTT × cross-engine DV read amplification. |

---

## 6. Primary References (Verified DOIs & Specifications)

- Shneiderman, B. (1973). *Optimum Data Base Reorganization Points.* Communications of the ACM, 16(6), 362–365. `doi:10.1145/362534.362545`
- Cárdenas, A. F. (1975). *Analysis and Performance of Inverted Data Base Structures.* Communications of the ACM, 18(5), 253–263. `doi:10.1145/360762.360767`
- Severance, D. G., & Lohman, G. M. (1976). *Differential Files: Their Application to the Maintenance of Large Databases.* ACM TODS, 1(3), 256–267. `doi:10.1145/320473.320484`
- Yao, S. B. (1977). *Approximating Block Accesses in Database Organizations.* Communications of the ACM, 20(4), 260–261. `doi:10.1145/359461.359475`
- Christodoulakis, S. (1983). *Estimating Block Transfers and Join Sizes.* ACM SIGMOD Record, 13(4), 40–54. `doi:10.1145/582192.582203`
- Christodoulakis, S. (1984). *Implications of Certain Assumptions in Database Performance Evaluation.* ACM TODS, 9(2), 163–186. `doi:10.1145/329.318578`
- Héman, S., Nes, N., Zukowski, M., & Boncz, P. (2010). *Positional Update Handling in Column Stores.* ACM SIGMOD 2010, 543–554. `doi:10.1145/1807167.1807227`
- Athanassoulis, M., et al. (2016). *Designing Access Methods: The RUM Conjecture.* EDBT 2016, 461–466. `doi:10.5441/002/edbt.2016.42`
- Sarkar, S., Papon, T. I., Staratzis, D., & Athanassoulis, M. (2020). *Lethe: A Tunable Delete-Aware LSM Engine.* ACM SIGMOD 2020, 893–908. `doi:10.1145/3318464.3389757`
- Fielding, R., Nottingham, M., & Reschke, J. (2022). *RFC 9110: HTTP Semantics — Section 14.1.2 (Byte Ranges).* IETF.
- Protocol specifications: Delta Transaction Log Protocol `v4.4.1`, Apache Iceberg Table Spec `v3` & Puffin Spec, DuckLake `1.1` Specification.
