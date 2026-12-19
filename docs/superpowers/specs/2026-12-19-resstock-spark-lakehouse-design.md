# Design: ResStock Spark Lakehouse (local, near-production)

Status: draft for builder check · 2026-12-19 · supersedes `docs/PLAN_resstock_v1_v2.md`

Who decided each point is marked: **(user)** means the project owner chose it, and
**(call)** means it was proposed during design and the owner can still change it.

---

## 1. Intent

A portfolio project that convinces recruiters and interviewers the owner has
**used Spark for real and understands why it behaves the way it does**: how
work gets split across a cluster, where shuffles come from, and why skew,
small files and memory pressure hurt. Showing that the owner knows how to
write PySpark is not enough.

The project processes one state of NREL ResStock building-energy data through
a local lakehouse. The business result, how home electricity use changes with
heat pumps, is only the vehicle. **The deliverable is the set of Spark
experiments, each backed by evidence**, running on a pipeline built to
near-production standards. **(user)**

## 2. Goals, non-goals, anti-goals

**Goals**
- G1. A pipeline that runs end to end locally from one command, with
  re-runs that never duplicate data. **(user: near-production)**
- G2. Eleven Spark experiments (§7), each reproducible with one command and
  written up with numbers plus Spark UI screenshots. **(user: concepts +
  distributed processing; call: the specific list)**
- G3. A README that lets a recruiter understand the project in about 5
  minutes, and lets an engineer clone it and reproduce the results. **(call)**

**Non-goals** (each was considered and dropped)
- Proving that one machine isn't enough. It can't be shown locally. **(user)**
- A cloud deployment or any AWS spend. **(user)**
- A daily schedule or live data feed. ResStock is static. **(user)**
- An analytics product or dashboard. **(user)**
- More than one state. Massachusetts is an optional later add-on (§10). **(user)**

**Anti-goals** (the project fails if any of these happen, even if the code works)
- A staged setting presented as natural. Every artificial setting (smaller
  executor memory, lowered AQE thresholds, broadcast turned off) must be named
  in its experiment write-up, with the reason.
- Timings that measure the home internet connection. No experiment reads
  from the public S3 bucket.
- A tool with no job an interviewer could ask about. Every component in §5
  has a stated purpose.
- Claims of scale that weren't measured.
- Scope creep that brings back the overwhelm that led to this reset.

## 3. Constraints

| Constraint | Value | Consequence |
|---|---|---|
| Machine | Windows + WSL2, 32 cores visible. Host has 64 GB RAM, but **WSL sees 31 GB** (no `.wslconfig`, so the default is half). **The WSL limit stays as it is** **(user)** | All containers together must fit in about 28 GB |
| Disk | Hundreds of GB free | Not a constraint |
| Internet | ~12 Mbps, unstable (latency spikes up to 600 ms) | Download Vermont once (~3 h). Downloads must resume and retry per piece |
| Budget | $0 | Everything runs locally. Public ResStock reads are anonymous and free |
| Docker | Docker Desktop is installed on Windows | All services run under Docker Compose |
| Repo | **Reuse this repo (`project3`)** **(user)** | Tag the current CoinCap code (e.g. `coincap-final`) before removing it, so the old work stays reachable. Remove `docs/PLAN_resstock_v1_v2.md` and `zoom_out_report.md`, which this design replaces |

## 4. Data

**Source** (verified on 2026-12-19): ResStock 2025 AMY2018 release 1, public
bucket `s3://oedi-data-lake/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/`.
It is read anonymously, with no AWS account.

**Scope: Vermont only, upgrades 0 (baseline) and 4 (cold-climate heat pump).** **(user)**

| Fact (Vermont) | Value | Status |
|---|---|---|
| Buildings | 1,342 (4th-smallest state; Wyoming is smallest at 1,101) | ✅ counted from metadata |
| Timeseries files | 2,684 (one per building per upgrade) | ✅ |
| Raw size | 16.3 GB for both upgrades | ✅ |
| Rows per file | 35,040 (15-minute intervals for 2018); ~94M rows total | ✅ |
| Columns per file | 192, of which about half are `*_intensity` duplicates | ✅ |
| Homes the heat pump applies to | 616 of 1,342 (46%). For the rest, the upgrade-4 file is byte-identical to the baseline | ✅ |
| Counties | 14. The biggest has 277 buildings, the average about 96, the smallest 21. The biggest is only 2.9× the average, which is too mild for a skew demo | ✅ |
| Building types | Single-Family Detached is 66% | ✅ |
| Timestamps | Mark the end of each interval, with no timezone | ⚠️ Confirm local standard time in `ResStockTechnicalReferenceGuide_2025_1.pdf` |

**Inputs used**
1. `metadata_and_annual_results/by_state/full/parquet/state=VT/VT_upgrade{0,4}.parquet`:
   building attributes, `weight`, applicability and county.
2. `timeseries_individual_buildings/…`: the per-building 15-minute files.
   Build keys from `manifest.json` key templates, not by listing folders, and
   test key rendering on upgrade 0 specifically. The release uses a different
   upgrade-ID format in different places.
Weather files are **not** used **(call)**. They were planned only for the skew
experiment, and a load-to-weather join on county and hour doesn't skew
(see E4).

**Download all 2,684 files, including the byte-identical copies.** **(call)**
They cost about 50 extra minutes, but they let a data check prove the
byte-identical fact, and they give the experiments more data.

## 5. Architecture (Approach A, see §9)

```text
public S3 (ResStock) ──fetch once──► SeaweedFS bucket "raw" (original files, unchanged)
                                            │
                       Spark standalone cluster (1 master + 4 workers)
                                            │ PySpark jobs
                                            ▼
                         Iceberg tables in SeaweedFS ("silver")
                                            │ dbt-spark via Spark Thrift Server
                                            ▼
                         Iceberg tables in SeaweedFS ("gold")

Iceberg REST catalog keeps track of every table.
Dagster runs every step: 28 partitions (14 counties × 2 upgrades), with retries.
Spark History Server keeps the UI of finished jobs, which is the evidence for the write-ups.
```

### 5.1 Components and why each exists

| Component | Job in this project | Decided |
|---|---|---|
| **Spark standalone cluster** in Docker (master + 4 workers) | Runs every transformation. Separate executors make shuffles, task distribution and worker failure real and visible, which local mode can't show | user (Spark is the star); call (standalone cluster) |
| **SeaweedFS** (S3 API) | Object storage for raw files and Iceberg data. Replaces MinIO, whose community edition was archived in 2026 | user |
| **Iceberg** tables + **REST catalog** | Table format: snapshots, time travel, tags, compaction, partition specs. The REST catalog mirrors how real lakehouses track tables | user (Iceberg); call (REST catalog) |
| **dbt** (dbt-spark through Spark Thrift Server) | Builds and tests the gold tables in SQL, with Spark as the engine | user (dbt); call (dbt-spark) |
| **Dagster** | Runs the one-time backfill as 28 partitions: retries flaky downloads, skips finished pieces, re-runs one piece after a fix. Shows dbt models as assets (`dagster-dbt`) | user |
| **Spark History Server** | Keeps the Spark UI of finished jobs, so experiment screenshots can be taken after the run | call |
| **Postgres** | Storage for Dagster and the catalog | call |

### 5.2 Layers and tables

| Layer | Table | Grain | Built by |
|---|---|---|---|
| raw | files in bucket `raw/`, original layout | one file per building × upgrade | Dagster fetch asset |
| silver | `building_dim` | building × upgrade | Spark job |
| silver | `building_type_dim` | building type (5 rows: label, family group, typical size) | Spark job, from metadata. Exists for E4 |
| silver | `building_load_15min` | building × upgrade × 15-min timestamp; ~15 load columns | Spark job, one Dagster partition per county × upgrade |
| silver | `upgrade_delta_15min` | building × 15-min timestamp, applicable buildings only: upgrade 4 minus baseline | Spark job (the big join) |
| gold | `fct_county_hourly_load` | county × hour × upgrade × end use, weighted (Σ load × weight), with `models_used` | dbt |
| gold | `fct_upgrade_impact_county` | county (plus a Vermont total): annual kWh change, peak change, winter vs summer peak | dbt |

**Keep 15-minute grain in silver** **(call)**. It's the largest data the
experiments can use. Gold aggregates to hours.

**Load columns kept** (final list fixed in step 1 of §8): total electricity,
heating, heating fans/pumps, heat-pump backup, cooling, cooling fans/pumps,
hot water, PV, net, and total gas, oil and propane.

### 5.3 Correctness rules

- **Re-runs replace, never add.** Each Dagster partition (county × upgrade)
  overwrites exactly its own slice of `building_load_15min` in one Iceberg
  commit. A crashed run leaves the previous snapshot intact.
- **Each step writes in one atomic commit.** No separate "done" log can
  disagree with the data. What is in the table is what finished.
- **Fetch is per file and resumable.** A file already in `raw/` with the
  expected size is skipped. Transient errors retry with backoff.
- **Data checks** (Dagster asset checks at ingest, dbt tests in gold; each
  check lives in exactly one place):
  - raw: 35,040 rows per file, with contiguous 15-minute timestamps;
  - silver: `(bldg_id, upgrade, timestamp)` unique; every load row has a
    `building_dim` row; loads are non-negative except PV and net;
    non-applicable buildings have a zero delta;
  - gold: not-null and unique keys; Vermont total weight equals the sum of
    the metadata weights.

### 5.4 Resource budget (call)

Default cluster: 4 workers × 4 cores × 4 GB. The other services total
roughly 8 GB, so the stack fits in about 24 GB, inside the 31 GB WSL limit.
Experiments change worker count and memory per run (E9, E11). The WSL
limit is not raised **(user)**, so no setup may need more than about 28 GB
in total.

## 6. How it runs (call)

```text
make up            # docker compose up: all services
make fetch         # Dagster backfill of the fetch asset (28 partitions); ~3 h, once
make backfill      # Dagster backfill: silver → upgrade delta → dbt gold → checks
make experiment NAME=<e1..e11>   # runs one experiment, saves metrics
make test          # ruff + pytest + dbt compile
```

A new ResStock release, or a bug fix, is handled by re-running `make backfill`
(or one partition in the Dagster UI). Each run creates a new Iceberg snapshot.

## 7. The experiments (the core deliverable)

Each experiment has a question, two or more setups that differ in exactly one
setting, a command that runs them, the metrics collected (from the Spark
History Server REST API or event logs), and a write-up in
`docs/experiments/<id>.md` with numbers and screenshots. **Every staged setting
is named.**

| ID | Concept | Setups compared | Main evidence |
|---|---|---|---|
| E1 | Reading many small files | Default split settings vs tuned (`maxPartitionBytes`, `openCostInBytes`) on the 2,684 raw files | Task count, run time |
| E2 | Reading only what you need | `SELECT *` vs the ~15 needed columns | Bytes read |
| E3 | Join strategies | Shuffle join vs broadcast join (building_dim) vs storage-partitioned join (both sides bucketed by `bldg_id` in Iceberg, so no shuffle) for the upgrade delta | Query plans, shuffle bytes, time |
| E4 | Skew | Load joined to `building_type_dim` on building type (Single-Family Detached is 66% of rows, so one task gets most of the data), broadcast off: AQE skew handling off vs on. Then show that broadcast removes the problem. The write-up also explains why a natural county + hour join would *not* skew (122,640 keys spread evenly) | Task-time spread, stage time |
| E5 | Writing good files | Unplanned write vs a planned partition spec and file size; then compaction of small files | File count and size distribution |
| E6 | Iceberg table history | Snapshot per run, time travel to before a fix, a tag per release | Snapshot listing, before/after query |
| E7 | How a job gets split | One annotated walkthrough: driver → stages (split at shuffles) → tasks → executors | Annotated Spark UI screenshots |
| E8 | Partitions = parallelism | Shuffle partitions: too few vs ~2–3× total cores vs far too many | Task timeline, run time |
| E9 | Adding workers | Same job on 1, 2 and 4 workers | Run time chart, and where it levels off |
| E10 | Surviving a failure | Kill a worker container mid-job | Failed and re-run tasks; the job still completes |
| E11 | Memory pressure | 1 GB vs 2 GB vs 4 GB executors on the same shuffle-heavy job | Spill bytes, run time |

Vermont fits in memory with normal settings, so E4 and E11 rely on staged
settings: a join to a tiny table with broadcast turned off, and small executors. Their write-ups say so,
along with what the default would have done.

## 8. How the work is done

### Who writes the code (user)

**The owner writes almost all of it.** Claude explains each step, points to
the next piece, and reviews what the owner wrote, but writes very little code
itself. This follows from §1: the owner must be able to defend every line,
the setup included, in an interview.

What this means for the plan:
- Tasks are small, one concept each. Each says what to build and why, names
  the Spark or tool concept it teaches, and ends with a check the owner runs
  (a command plus the expected output).
- Setup tasks (Docker, SeaweedFS, catalog, Thrift Server, Dagster) need the
  most guidance, because that is where the owner is most likely to get stuck.
  Each one gets a known-good check before moving on.
- Experiment conclusions are always written by the owner.

### One finish line (user)

There is no intermediate milestone. The setup is built first, then all 11
experiments, in the order below. Nothing counts as done until the end.
(Considered and rejected: a "thin slice" with 4 experiments as an early finish line.)

### Build order (call)

1. **Smoke test and discovery.** Tag the CoinCap code and clear the repo
   (§3). Bring up SeaweedFS + catalog + Spark, then
   write and read one Iceberg table. If SeaweedFS fails, fall back to RustFS.
   Confirm the timestamp timezone. Fix the load-column list. Fetch a few
   Vermont files and measure.
2. **Fetch.** Download all of Vermont through Dagster (~3 h, resumable).
3. **Silver.** `building_dim`, `building_type_dim`, `building_load_15min`,
   `upgrade_delta_15min`, with checks.
4. **Gold.** dbt models and tests.
5. **Experiments.** E1–E11 with write-ups.
6. **Packaging.** README, architecture diagram, ADRs, CI green.

## 9. Approaches considered

| Approach | Summary | Trade-off | Outcome |
|---|---|---|---|
| **A. Everything on Spark, small-cloud setup** | S3-compatible store + Iceberg REST catalog; dbt runs on Spark via Thrift Server | ~12 containers, and Thrift Server setup takes effort | **Chosen.** Spark runs every step, and the shape matches S3 + catalog in industry |
| B. Spark for heavy work, DuckDB for gold | dbt-duckdb reads Iceberg | Simpler dbt, but gold leaves Iceberg and Spark stops being the star at the end | Rejected |
| C. Bare minimum | Local disk, catalog in Postgres, no object store | Fewer containers, less production-like | Rejected |

Other decisions and their history:
- **Orchestrator:** none → Airflow → **Dagster**. Without one, the
  backfill's retry and resume logic would be rebuilt by hand. Dagster was
  chosen over Airflow to learn it. **(user)**
- **Object store:** MinIO → **SeaweedFS** (MinIO's repo was archived in 2026;
  SeaweedFS is active and Apache 2.0). **(user)**
- **Data:** a daily EIA-930 feed was considered and dropped, because it
  doesn't relate to static ResStock data. **(user)**
- **Scope:** New England (339 GB, 2.6 days to download) → **Vermont**. **(user)**

## 10. Left to the builder

- Exact versions of Spark, Iceberg, dbt-spark, Dagster and the REST catalog.
  Pick the newest Spark that the Iceberg runtime, dbt-spark and the catalog
  all support, and record the choice in an ADR.
- Which REST catalog implementation (for example Lakekeeper or Apache
  Polaris). Criteria: maintained, runs in Docker, works with an S3 endpoint
  using path-style access, and persists to Postgres.
- How Dagster submits Spark jobs. Note that standalone mode runs Python
  drivers in client mode, so the driver container must be reachable from the
  workers.
- The Iceberg partition spec for silver tables. It must allow both cheap
  per-(county, upgrade) overwrites (§5.3) and the storage-partitioned join in E3.
- CI mechanics: pytest with local-mode Spark and a file-based Iceberg catalog
  on a tiny committed fixture; dbt via dbt-spark's in-process `session`
  method, or `dbt compile` only.
- ADR list. At minimum: SeaweedFS over MinIO, Dagster, Iceberg REST catalog,
  standalone Spark in Docker, Vermont only.
- **Optional later:** add Massachusetts (11,638 buildings) as more partitions,
  for real state-vs-state skew.
