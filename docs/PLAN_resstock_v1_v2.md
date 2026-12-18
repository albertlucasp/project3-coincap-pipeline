# Plan: Residential Electrification Load Lakehouse

**v1 (project3 reborn):** DuckDB + dbt, New England scope. **v2 (project5):** Spark, national scope.

Status: draft for review · Written 2026-12-18 · Facts marked ✅ were checked directly against the public buckets on 2026-12-18. Facts marked ⚠️ are estimates or still need verifying.

---

## 1. The story this project tells

> "We built the pipeline on DuckDB because it was the right tool for New England. Then the planning team asked for national coverage, several electrification scenarios and 15-minute building-level data analysts can query ad hoc. We measured where the DuckDB design stopped coping, and moved the heavy layer to Spark. Here are the numbers, the cost, and what stayed the same."

**Business question.** If homes switch to cold-climate heat pumps:
- How does residential electricity demand change, hour by hour?
- How much of that change is driven by weather?
- Does the peak move from summer to winter?

**Persona.** A utility or grid planning analyst.

**What success means:**
- **v1:** a production-grade pipeline that answers the question for ISO New England and runs a daily live leg.
- **v1 also:** a measured "scale ladder" showing where its design stops coping.
- **v2:** the national version on Spark, reconciled against v1's numbers for New England, plus a decision record backed by real benchmark numbers.

---

## 2. Data sources

| # | Source | Role | v1 scope size | Access | Join keys | Refresh |
|---|---|---|---|---|---|---|
| 1 | **ResStock 2025 AMY2018 release 1**, individual-building timeseries (`oedi-data-lake`, us-west-2) | Core fact table: 15-min simulated load per building | ✅ ISO-NE: 26,543 buildings per upgrade, **169.7 GB (upgrade 0) + 169.6 GB (upgrade 4)**, 930M rows per upgrade | Anonymous S3, CC BY 4.0 | `bldg_id`, `timestamp` | Static per release (yearly) |
| 2 | ResStock `metadata_and_annual_results` (Parquet per state per upgrade) | Building dimension: weight, county, ISO region, building type, fuel, applicability | ✅ about 1.7–2.4 MB per state per upgrade (VT), 771 columns | same | `bldg_id`, `upgrade`, `in.county` (GISJOIN), `in.iso_rto_region` | Static |
| 3 | ResStock `weather/` county CSVs | Hourly weather used by the simulation (2018) | ✅ about 480 KB per county; New England has 67 counties | same | county GISJOIN, hour (**local standard time**) | Static |
| 4 | NOAA **GHCNh** (`noaa-ghcnh-pds`, by-year Parquet) | Observed hourly weather: 2018 to check the simulation's weather, current year for the live leg | ✅ 2024 is 6.5 GB nationally across 17,338 stations; New England is a small subset | Anonymous S3 | station ID, lat/lon, UTC hour | Daily (2026 files updated 2026-12-17) |
| 5 | **EIA-930** hourly operations via PUDL (`s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/core_eia930__hourly_operations.parquet`) | Observed grid demand by balancing authority (BA) for validation and the live leg | ✅ 93 MB for the whole US | Anonymous S3, no API key | BA code (`ISNE`), UTC hour | Nightly |
| 6 | **EIA-861** yearly sales via PUDL (`core_eia861__yearly_sales.parquet`) | Annual residential sales by state, as a calibration check | ✅ 3.4 MB | same | state, year | Yearly |
| 7 | ResStock `geographic_information/` (PUMA GeoJSON, `spatial_tract_lookup_table.csv`) + Census TIGER/ACS (optional) | Geography dimension and housing-unit check | ✅ 39 MB tract lookup | Public | GISJOIN ↔ FIPS | Static |

### Crosswalk to EIA-930
The ResStock metadata has `in.iso_rto_region` (values: CAISO, ERCOT, MISO, NEISO, NYISO, PJM, SPP, None).
- In v1, `NEISO` maps to EIA-930 BA code `ISNE`.
- In v2 the same mapping covers all 7 ISOs. Non-ISO areas ("None") need EIA-861 service-territory data (utility → county, then utility → BA) if wanted.

GISJOIN to FIPS is plain string logic: `G5000110` → state `50`, county `011`.

### Facts verified on a sample Vermont building
- A timeseries file has **192 columns and 35,040 rows**. Timestamps run from `2018-01-01 00:15` to `2019-01-01 00:00`, which means they mark the **end of each interval**, and they carry **no timezone**. ⚠️ Confirm that they are local standard time, as the weather files are documented to be.
- About half the columns are `*_intensity..kwh_per_ft2` duplicates. Drop them in silver.
- The metadata has an `applicability` column. **Only 616 of 1,342 Vermont buildings (46%) get upgrade 4.** For the rest, the upgrade-4 file is **byte-identical** to the baseline file (checked with `cmp`). Three consequences:
  - a data-quality test: non-applicable buildings must have zero delta;
  - a storage and compute saving in v2;
  - a trap: an unweighted average over all buildings understates the effect.
- The weights for Vermont sum to **340,739 dwelling units**. Compare that with ACS housing units as a sanity test.

### Known issues to design around (from the release `manifest.json`)
- **Upgrade ID formatting** differs by location: `upgrade=0` in folder names, `up00` in aggregate file names, `-0` in timeseries file names. Build every key from the manifest's key templates, and test with **upgrade 0 specifically**: code tested on upgrade 10 or higher can fail silently on the baseline.
- `data_dictionary.tsv` has several header variants, so parse it by column name, not position. `enumeration_dictionary.tsv` is cp1252-encoded, not UTF-8.
- **Maine wall types are mis-characterised** in the source data. The manifest says energy results are "believed little affected". Record it in the data-quality notes, and possibly in a dashboard footnote.
- Sample size: at least about 1,000 building models are needed per conclusion. **County-level results in rural counties are unreliable.** Make claims at state or ISO level, and expose `models_used` on any county mart.
- ResStock is **residential only**, while EIA-930 is **total load**. Validation compares shape, correlation and residential share, not equality.
- Don't list folders of 550k objects. Use `manifest.json` / `catalog.json` to enumerate keys.

---

## 3. v1 design (project3): DuckDB, dbt, Dagster

### 3.1 Scope
- **Geography:** ISO New England, which is 6 states: VT, NH, ME, RI, CT, MA. It maps to exactly one EIA-930 BA, and its heating-dominated climate suits a heat-pump story.
- **Scenarios:** upgrade 0 (baseline) and upgrade 4 ("Typical Cold Climate Ducted Air Source Heat Pump Circa 2025").
- **Resolution:** hourly in silver and gold. 15-minute data is read but not kept at building level; that requirement is held back for v2.
- **Dev slice:** Vermont (1,342 buildings, 8.2 GB per upgrade).

### 3.2 Architecture

```
OEDI S3 (immutable, versioned by release) ──┐
NOAA GHCNh S3 ──────────────────────────────┤      ┌──────────────┐     ┌───────────────┐
PUDL EIA-930 / EIA-861 S3 ──────────────────┼────► │ Ingest + log │ ──► │ Silver Parquet │ ──► dbt-duckdb gold ──► marts / dashboard
ResStock metadata + weather ────────────────┘      └──────────────┘     └───────────────┘
                                   orchestrated by Dagster (static partitions: state × upgrade; daily partitions: live leg)
```

**Raw layer ("bronze"), no full copy.** The OEDI release is immutable, so it *is* the raw layer. There is no need to copy 340 GB.
- `ops.ingest_log` records, for every source object processed:
  - object key, size and ETag;
  - release ID, upgrade and state;
  - row count and status;
  - run ID and timestamp.

  This makes runs reproducible and incremental: only keys not yet logged get processed.
- Small or changing sources (metadata, weather, GHCNh slices, PUDL files) are copied into `bronze/`, with dated paths.
- ⚠️ If bandwidth is poor, add an optional local cache. 340 GB is about 7.6 h at 100 Mbps.

**Silver layer (Parquet, Hive-partitioned `upgrade=/state=`):**
- `building_load_hourly`: one row per `bldg_id × upgrade × hour`, keeping about 15 columns:
  - electricity: total, heating, heating fans/pumps, heat-pump backup, cooling, cooling fans/pumps, hot water, EV charging, PV, net;
  - fossil fuel totals (gas, oil, propane), to show fuel switching.

  The final column list is fixed in Phase 1. For ISO-NE that is 26,543 × 8,760 × 2 ≈ **465M rows**.
- `building_dim`: metadata for both upgrades, including `weight`, `applicability`, county GISJOIN, PUMA, `iso_rto_region`, building type, heating fuel, vintage and floor area.
- `weather_county_hourly`: ResStock weather converted to UTC.
- `ghcnh_hourly`: quality-code filtered, deduplicated across report types, resampled to the hour.
- `eia930_hourly`: ISNE demand in UTC.
- Writes are **atomic per partition** (write to temp, then swap). This is the CoinCap transactional lesson applied.

**Gold layer (dbt-duckdb):**

| Model | Grain | Purpose |
|---|---|---|
| `fct_county_hourly_load` | county × hour × upgrade × end use | Weighted roll-up (Σ load × weight), carrying `models_used` |
| `fct_iso_hourly_load` | ISO × hour × upgrade | Regional demand curve |
| `fct_upgrade_impact` | building, rolled up to county/ISO | Upgrade 4 minus baseline, joined on `bldg_id + hour`, applicable buildings only: annual kWh change, peak change, winter-versus-summer peak shift, gas displaced |
| `fct_weather_sensitivity` | county × building type × season | Load response to heating and cooling degree-hours, fitted with `regr_slope` in SQL |
| `fct_validation_eia930` | ISO × hour (2018) | Modelled residential load against ISNE observed demand: correlation, peak-hour alignment, residential share |
| `fct_validation_eia861` | state × year (2018) | Modelled annual residential kWh against reported residential sales |
| `fct_demand_nowcast_daily` | ISO × day (live) | Applies the 2018-fitted sensitivities to current GHCNh weather and compares with current EIA-930 ISNE demand |

### 3.3 Production practices (carried over from the CoinCap review)
- **One command** (`resstock run --scope vt|isone --upgrades 0,4`) plus Dagster assets. Exit code is non-zero on any failure.
- **Config** comes from environment variables, with one source of truth for paths. A `DATA_ROOT` URI (`file://…` in v1, `s3://…` in v2) means the storage swap is a config change.
- **Idempotent, incremental loads** driven by `ops.ingest_log`. No "latest file" logic.
- **Data contracts**, checked in Python at ingest and repeated in dbt tests:
  - 35,040 rows per file;
  - contiguous timestamps;
  - non-negative loads, except PV and net;
  - `(bldg_id, upgrade, hour)` unique;
  - every load row has a `building_dim` row;
  - delta = 0 for non-applicable buildings;
  - Σ weight per state within tolerance of ACS housing units.
- **Freshness checks** on GHCNh and EIA-930 (the live leg). Alert if the daily partition is missing.
- **Tests and CI** (GitHub Actions): ruff, pytest (key builders, GISJOIN→FIPS, timezone handling, upgrade-0 key rendering), and `dbt build` on a tiny committed fixture (2 buildings × 2 days). CI never touches S3.
- **Docs:**
  - a README with a quickstart;
  - an architecture diagram;
  - a `docs/data_contract.md`;
  - an ADR `docs/adr/0001-duckdb-for-v1.md` written at the start, stating the expected limits up front.

### 3.4 Scale ladder

Run the same code at increasing scope on the laptop. Record for each stage:
- wall time and peak memory use;
- DuckDB spill bytes;
- disk used and S3 throughput;
- any failures.

Tools: `/usr/bin/time -v`, DuckDB profiling, and Dagster run metadata.

| Rung | Scope | Files | Raw size | Rows (15-min) | Expectation |
|---|---|---|---|---|---|
| R1 | VT, upgrades 0+4 | 2,684 | ✅ 16.3 GB | 94M | Easy. Dev loop. |
| R2 | ISO-NE, upgrade 0 | 26,543 | ✅ 169.7 GB | 930M | Fine (v1 target) |
| R3 | ISO-NE, upgrades 0+4 | 53,086 | ✅ 339.2 GB | 1.86B | Fine to strained: the 0-vs-4 join is the test |
| R4 | ISO-NE + NY, upgrades 0+4 | 120,292 | ⚠️ ~766 GB (NY upgrade 0 measured at 213.5 GB; NY upgrade 4 assumed similar) | 4.2B | Expected to strain the laptop: spills, disk and runtime |
| R5 | National, 4 upgrades (v2 requirement) | ~2.2M | ⚠️ ~14.2 TB, if upgrades are similar in size to the baseline's 3.55 TB | ~77B | Not feasible on a laptop. This is the v2 input. |

**v1 is done when** R1–R3 run green end to end, the live leg has run daily for at least a week, and R4 has been measured. Whether R4 succeeds or fails, the numbers go into `docs/benchmarks/v1_scale_ladder.md`.

### 3.5 v1 phases

| Phase | Work | Exit criteria | Size |
|---|---|---|---|
| **0. Reset and foundations** | Tag the CoinCap state (`coincap-final`), then clear the tree. Set up package layout, config, CLI, logging, CI skeleton, fixture, ADR 0001. | CI green on an empty pipeline | S |
| **1. Discovery spike** | Read the README, data dictionary and Technical Reference Guide. Confirm the timestamp timezone. Fix the column list. Measure per-file read time from S3 with DuckDB `httpfs`, and silver size on VT. | `docs/data_contract.md` written; silver size known | S |
| **2. Ingestion** | Key builder from the manifest templates, `ops.ingest_log`, per-file transform to hourly silver, metadata and weather loaders, atomic partition writes. | R1 (VT) silver complete, all contracts passing | M |
| **3. Modelling** | dbt staging, intermediate and marts listed above, plus tests. | Gold for VT; upgrade impact and validation marts look sane | M |
| **4. Live leg** | Daily GHCNh and PUDL EIA-930 ingestion, freshness checks, nowcast mart, Dagster schedules. | 7 consecutive green daily runs | M |
| **5. Scale ladder** | R2 → R3 → R4 with measurements. | Benchmark doc plus a "limits of v1" section in the ADR | M |
| **6. Packaging** | README, diagram, docker-compose (Dagster, plus MinIO if chosen), optional dashboard (Evidence or Streamlit). | A stranger can run R1 from the README | S |

---

## 4. The v2 trigger: requirement change

Write this as a GitHub issue before v2 starts, so the bar is set before anything is measured:

> **Planning team request:**
> 1. National coverage (51 states).
> 2. An electrification bundle of upgrades: 4 (cold-climate heat pump), 9 (heat-pump water heater), 20 (EV Level 2 charging).
> 3. **15-minute resolution kept at building level**, so analysts can query arbitrary segments, e.g. "pre-1980 homes with electric resistance heat in cold climates".
> 4. Validation against all 7 ISOs in EIA-930.
> 5. Full reprocessing within **N hours** whenever a new ResStock release lands.

Why this breaks the v1 design:
- **Disk.** Building-level 15-minute silver for about 77B rows cannot live on a laptop. That holds even after pruning columns, though the silver size measured on VT will confirm the exact figure.
- **Joins.** The upgrade-versus-baseline join becomes about 19B × 19B rows per scenario at 15-minute grain.
- **Small files.** There are about 2.2M input files.
- **Reprocessing time.** Multi-hour jobs need fault tolerance, so a failed worker doesn't mean starting over.

**Honesty clause.** v2 also benchmarks **DuckDB on one large cloud VM** in us-west-2, the strongest scale-up competitor. The decision criteria are fixed in the issue before measuring: wall time against N hours, cost per run, recovery from failure, and support for ad-hoc queries. If the big VM wins on some criteria, the ADR says so.

---

## 5. v2 design (project5): Spark

- **Compute:**
  - AWS EMR Serverless in **us-west-2**, the same region as OEDI and PUDL, so there are no transfer costs and throughput is high.
  - Develop locally with PySpark on the VT slice (optionally on Databricks Free Edition).
  - Then move to EMR at VT scale, then ISO-NE, then national.
- **Storage:** your own S3 bucket in us-west-2, holding **Delta Lake** tables (path-based, no catalog service needed at first).
- **Jobs:**
  1. `build_manifest`: enumerate keys from `manifest.json` templates plus metadata (not S3 LIST) into `ops.file_manifest`, with applicability per `(bldg_id, upgrade)`.
  2. `bronze_to_silver`: read OEDI Parquet in place with an explicit schema and column pruning, lineage from `_metadata.file_path`, and both 15-minute and hourly outputs.
     - Tune for 550k small files per upgrade (`maxPartitionBytes`, `openCostInBytes`).
     - Skip upgrade files for non-applicable buildings, since they are baseline copies.
     - Write to Delta partitioned by `upgrade/state`, handling skew between big and small states (CA/TX against VT).
  3. `upgrade_impact`: co-partition baseline and upgrade by `state` and a `bldg_id` bucket to avoid a full shuffle. Show the naive shuffle join against the co-partitioned join in the Spark UI.
  4. `rollups`: weighted county/ISO × 15-minute × upgrade × end-use aggregation over about 77B rows. Demonstrate AQE skew handling.
  5. `validation`: EIA-930 for all 7 ISOs, plus EIA-861 by state.
  6. `maintenance`: Delta `MERGE` for release reprocessing, `OPTIMIZE` with Z-order or clustering on `bldg_id`, and `VACUUM`.
- **Gold:** aggregates are small (county × hour), so dbt models stay. Either use dbt-duckdb with `delta_scan` (reusing v1's models with minimal change) or dbt-spark. Recommended: keep dbt-duckdb.
- **Reconciliation test:** v2 output for ISO-NE must match v1 gold within tolerance. This gives v1 to v2 a clear correctness proof.
- **Cost guardrails:**
  - billing alarm at $20 and $50;
  - auto-stop on all compute;
  - one full-national run only after ISO-NE costs are measured and extrapolated.
- ⚠️ **Cost estimate.** Column pruning means far less than 14 TB is actually read. Plan on **$100–200 of credits for all of v2, including failed runs**, and replace this with measured numbers after the ISO-NE run.

### v2 phases

| Phase | Work | Size |
|---|---|---|
| 0 | AWS account, credits, billing alarms, bucket, IAM; write the trigger issue | S |
| 1 | Port silver to PySpark and run locally on VT; parity test against v1 VT silver | M |
| 2 | EMR Serverless at VT, then ISO-NE; reconcile against v1 gold; measure cost and time | M |
| 3 | National upgrade 0 | M |
| 4 | Upgrades 4, 9 and 20 with the co-partitioned upgrade-impact join; Spark UI before and after tuning | L |
| 5 | DuckDB big-VM benchmark on the same national workload | M |
| 6 | ADR `0002-move-heavy-layer-to-spark.md` with the numbers; Delta MERGE on a simulated new release | S |
| 7 | Gold, dashboard and README | S |

---

## 6. Proposed v1 repo layout

```
src/resstock_pipeline/
  config.py              # env-driven settings, DATA_ROOT URI
  cli.py                 # `resstock run …`
  keys.py                # manifest-template key builder (upgrade-0-safe)
  ingest_log.py
  sources/{resstock.py, ghcnh.py, eia.py}
  transforms/{building_load.py, weather.py}
orchestration/           # Dagster definitions (assets, partitions, schedules)
dbt/                     # staging / intermediate / marts + tests
tests/{unit/, fixtures/}
docs/{data_contract.md, adr/, benchmarks/}
.github/workflows/ci.yml
docker-compose.yml
```

---

## 7. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| Home bandwidth too slow for R3 and R4 | Ladder takes days | Read in place and keep only pruned hourly silver; run R4 overnight; or run the ladder on a cheap us-west-2 VM and say so |
| The big-VM DuckDB baseline matches Spark in v2 | Weakens the "why Spark" claim | Criteria fixed in advance; building-level ad-hoc queries and reprocessing SLA are the real drivers; report results honestly either way |
| Simulated data is mistaken for metered data | Credibility | State clearly that ResStock is simulated; validate against EIA-861 and EIA-930 and show the gap |
| Residential versus total-load mismatch in EIA-930 | Validation looks poor | Compare shape and correlation; optionally add ComStock (commercial) in v2 to cover more of total load |
| Release defects (upgrade ID formats, misplaced aggregates, Maine walls) | Silent wrong keys or data | Key builder from templates with upgrade-0 tests; individual timeseries only (avoids the misplaced aggregates); Maine flagged in docs |
| PUDL nightly schema changes | Live leg breaks | Pin to versioned PUDL releases for the 2018 validation; contract tests on the nightly table |

---

## 8. Decisions for you to make when reviewing

1. **v1 region:** ISO-NE (recommended: 6 states, 170 GB per upgrade, maps to one BA, Maine caveat) or NYISO (1 state equals 1 BA, 213 GB, no Maine issue, but dominated by NYC multifamily housing).
2. **Scenarios:** v1 = upgrades 0 + 4, v2 adds 9 + 20. Or pick a different bundle; see `upgrades_lookup.json`, e.g. 5 (dual-fuel heat pump) or 22 (EV with demand flexibility).
3. **v1 storage:** local filesystem with a `DATA_ROOT` URI (recommended, simpler), or MinIO via docker-compose (closer to v2, more setup).
4. **Orchestrator:** Dagster (recommended: partitions and dbt integration) or Airflow (more common in job ads).
5. **Repo:** reuse this repo (tag CoinCap, then clear and rename it, e.g. `grid-electrification-lakehouse`), or start a fresh repo and archive this one.
6. **v2 platform:** AWS EMR Serverless (recommended: same region as the data) or Databricks on AWS.
7. **Your hardware:** laptop RAM and free disk, and home bandwidth. These decide whether R3 and R4 run at home or on a cheap cloud VM.

## 9. Not yet verified
- Timezone of the ResStock timeseries timestamps. The weather CSVs are documented as local standard time; the timeseries need confirming in the Technical Reference Guide.
- Sizes and applicability rates for upgrades 9 and 20, and NY upgrade 4.
- PUDL EIA-930 column names, and that the BA code is `ISNE`.
- GHCNh licence terms (NOAA data is generally public domain).
- DuckDB `httpfs` throughput from your location to us-west-2.
- v2 cost figures. These are estimates until the ISO-NE run on EMR is measured.
