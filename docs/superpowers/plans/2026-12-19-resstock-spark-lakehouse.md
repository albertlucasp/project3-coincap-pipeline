# ResStock Spark Lakehouse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Execution mode chosen by the owner (spec §8):** the owner writes almost all code. Claude explains each task, points to the next piece, and reviews what the owner wrote. Claude does not write the task's code unless the owner asks.

**Goal:** A local Spark + Iceberg + dbt + Dagster lakehouse over Vermont ResStock data, plus 11 Spark experiments backed by evidence, all reproducible with `make` commands.

**Architecture:** Raw ResStock files are copied once into SeaweedFS (S3 API). A Spark standalone cluster (1 master + 4 workers) in Docker builds Iceberg silver tables, which are tracked by a Lakekeeper REST catalog. dbt runs through the Spark Thrift Server to build the gold tables. Dagster runs every step as assets, with 28 county × upgrade partitions. The Spark History Server keeps the evidence for the experiments.

**Tech Stack:** Spark 4.1.4 (Scala 2.13, Java 17), Iceberg 1.12.0, SeaweedFS 4.58, Lakekeeper v0.15.3, Postgres 17, Dagster 1.13.35 / dagster-dbt 0.29.35, dbt-spark 1.11.1 (PyHive), Python 3.12, uv, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-19-resstock-spark-lakehouse-design.md`

## Global Constraints

- Versions: Spark **4.1.4** is the newest Spark with an Iceberg runtime jar. Iceberg 1.12.0 ships `iceberg-spark-runtime-4.0_2.13` and `-4.1_2.13`, with nothing for 4.2 or later. Jars: `iceberg-spark-runtime-4.1_2.13-1.12.0`, `iceberg-aws-bundle-1.12.0`, `hadoop-aws-3.4.2` (Spark 4.1.4 is built on Hadoop 3.4.2) and AWS SDK v2 `bundle-2.29.52` (the version hadoop-aws 3.4.2 expects).
- Python is **3.12** everywhere: on the host, in every container, and on the driver and executors. PySpark refuses to run when the driver and worker Python versions differ.
- Memory: WSL sees 31 GB and is not raised. The running stack must stay under about **28 GB** in `docker stats`.
- $0 and no AWS account. The public bucket `oedi-data-lake` (region `us-west-2`) is read **unsigned** only.
- No experiment reads from public S3. Every staged setting is named in its write-up.
- Catalog name `lake`; namespaces `silver`, `gold`, `scratch` (scratch is for experiments). Lakekeeper warehouse `resstock` lives in bucket `lakehouse`. Raw files go to bucket `raw` under key `2025/resstock_amy2018_release_1/<manifest-relative key>`.
- Data facts (checked 2026-12-19): Vermont has 1,342 buildings, 14 counties and 2,684 timeseries files. Each file has 35,040 rows; the first timestamp is `2018-01-01 00:15:00` and the last is `2019-01-01 00:00:00` (end of interval, no zone). The timeseries files have **no `upgrade` column**, so it comes from the path. 616 buildings are applicable to upgrade 4, and building weights sum to 340,739. Expected silver rows: **94,047,360** for load and **21,584,640** for delta.
- `spark.sql.session.timeZone=UTC` in every Spark config, so `TIMESTAMP_NTZ` values never shift.
- Work on branch `feat/resstock-lakehouse`. Commit at the end of every task. Merging to `main` is the owner's call.

## Review Focus

These are the five failure cases most likely to bite. The spec implies them, but no feature test covers them, so each one is pinned by a test in the task listed.

1. **A host timezone leaks in.** The owner's machine runs on Asia/Jakarta (UTC+7). Any cast from `TIMESTAMP_NTZ` to `TIMESTAMP` would shift every hour by 7. The expected behaviour is that hours stay unchanged. Pinned by a test in Task 14 and in Task 21.
2. **A blocking check fails.** The expected behaviour is that nothing is committed and the table keeps its previous snapshot. Pinned in Task 17.
3. **A raw file is missing.** If a building's raw file is absent, the job must fail loudly and must not silently load fewer buildings. Pinned in Task 17.
4. **A source key returns 404.** The fetch must raise an error; it must not be treated as "skipped". Pinned in Task 10.
5. **An experiment starts on a busy cluster.** If another Spark app is holding cores, the runner must refuse to start the experiment, because the timings would be polluted. Pinned in Task 24.

---

## File Structure

```text
Makefile                      # every entry command (deps, build, up, smoke, fetch, backfill, experiment, test, lint)
pyproject.toml / uv.lock      # project "resstock-lakehouse", Python 3.12
.env.example                  # local-only dev credentials
scripts/fetch_build_deps.sh   # downloads Spark + jars once, verifies checksums
docker/
  compose.yaml
  spark/Dockerfile            # ONE image for every Python/Spark container
  spark/spark-defaults.conf
  seaweedfs/s3.json
  postgres/init.sql
  dagster/dagster.yaml, dagster/workspace.yaml
src/resstock/
  config.py                   # Settings from env
  keys.py                     # manifest key templates → object keys
  fetch.py                    # resumable public-S3 → SeaweedFS copy
  spark_session.py            # build_spark()
  tables.py                   # all Iceberg DDL
  transforms.py               # raw → silver column mapping
  checks.py                   # data-contract checks (CheckResult)
  jobs/common.py              # JobResult, report() via Dagster Pipes or stdout
  jobs/building_dim.py, building_type_dim.py, building_load.py, upgrade_delta.py, maintenance.py
  ops/bootstrap.py, ops/smoke.py
  orchestration/partitions.py, assets_raw.py, assets_silver.py, assets_gold.py, definitions.py, launch_backfill.py
  experiments/runner.py, submit.py, metrics.py, e01_small_files.py … e11_memory.py
dbt/                          # dbt project "resstock" (profiles.yml, models/gold/*, tests/*)
experiments/results/<eid>/    # committed metric JSON + summary.md
docs/experiments/eNN-*.md     # owner-written write-ups (+ img/)
docs/adr/NNNN-*.md
docs/data-notes.md
tests/                        # pytest, local Spark + file-based Iceberg catalog
.github/workflows/ci.yml
```

---

## Phase A: Foundation

### Task 1: Clean the repo and set up the new project skeleton

**Concept:** configuration comes from the environment, with one `Settings` object.

**Files:**
- Delete: `main.py`, `src/config.py`, `src/extract.py`, `src/load.py`, `dbt_coincap/`, `zoom_out_report.md`, `docs/PLAN_resstock_v1_v2.md`
- Create: `pyproject.toml` (replacing the old one), `.python-version` (`3.12`), `.env.example`, `Makefile`, `src/resstock/__init__.py`, `src/resstock/config.py`, `tests/test_config.py`
- Modify: `.gitignore` (add `docker/spark/downloads/`, `dbt/target/`, `dbt/logs/`, `experiments/results/**/tmp/`)

**Interfaces:**
- Produces: `Settings` (frozen dataclass) with fields `s3_endpoint: str`, `raw_root: str = "s3a://raw"`, `raw_bucket = "raw"`, `lake_bucket = "lakehouse"`, `catalog = "lake"`, `source_bucket = "oedi-data-lake"`, `release_id = "2025/resstock_amy2018_release_1"`, `state = "VT"`, `upgrades: tuple[int, ...] = (0, 4)`, `rows_per_file = 35040`, `first_ts = datetime(2018,1,1,0,15)`, `last_ts = datetime(2019,1,1,0,0)`; property `source_prefix` = `"nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/" + release_id + "/"`; method `raw_uri(key: str) -> str` = `f"{raw_root}/{release_id}/{key}"`; `load_settings(env: Mapping[str, str] = os.environ) -> Settings` (reads `RESSTOCK_S3_ENDPOINT`, default `http://seaweedfs:8333`).

- [ ] Prerequisites, checked once:
  - In Docker Desktop, open Settings → Resources → WSL integration and turn it on, so that `docker version` in WSL shows a **Server** section.
  - Install Java: `sudo apt install -y openjdk-17-jre-headless`, then `java -version` should print 17.
- [ ] `git switch -c feat/resstock-lakehouse && git tag coincap-final 2efc4f0 && git push origin coincap-final`. The tag keeps the CoinCap work reachable.
- [ ] Look at `.env`, `data/` and `warehouse/`. They hold ignored local CoinCap files that aren't in git. Delete them only if you no longer need them.
- [ ] Delete the files listed above.
- [ ] Write `pyproject.toml`:
  - `requires-python = "==3.12.*"`
  - deps: `pyspark==4.1.4`, `boto3`, `pyarrow`, `requests`, `dagster==1.13.35`, `dagster-webserver==1.13.35`, `dagster-postgres==0.29.35`, `dagster-dbt==0.29.35`, `dagster-pipes==1.13.35`, `dbt-core>=1.11,<1.13`, `dbt-spark[PyHive]==1.11.1`
  - dev group: `pytest`, `moto[s3]`, `ruff`
  - `[tool.pytest.ini_options] pythonpath = ["src"]`
  - ruff line-length 100

  Then run `uv sync`.
- [ ] Write `tests/test_config.py`:
  - `test_defaults`: `load_settings({}).raw_uri("a/b.parquet") == "s3a://raw/2025/resstock_amy2018_release_1/a/b.parquet"`
  - `test_endpoint_from_env`: `load_settings({"RESSTOCK_S3_ENDPOINT": "http://x:1"}).s3_endpoint == "http://x:1"`
  - `test_source_prefix_ends_with_slash`
- [ ] `uv run pytest tests/test_config.py -q`. Expected: FAIL (ModuleNotFoundError).
- [ ] Implement `config.py` with the interface above.
- [ ] Write the `Makefile` targets `test` (`uv run pytest -q`) and `lint` (`uv run ruff check . && uv run ruff format --check .`).
- [ ] Write `.env.example`:

  ```text
  AWS_ACCESS_KEY_ID=resstock
  AWS_SECRET_ACCESS_KEY=resstock-dev-secret
  AWS_REGION=us-east-1
  POSTGRES_PASSWORD=resstock-dev
  LAKEKEEPER__PG_ENCRYPTION_KEY=<openssl rand -hex 32>
  RESSTOCK_S3_ENDPOINT=http://seaweedfs:8333
  ```

  Then `cp .env.example .env` and fill in the key. These are local-only credentials.
- [ ] `make lint test`. Expected: 3 passed.
- [ ] Commit: `chore: replace CoinCap project with resstock-lakehouse skeleton`

### Task 2: Local Spark + Iceberg test fixture

**Concept:** a SparkSession and its catalogs. Iceberg tables are files plus metadata, tracked by a catalog.

**Files:**
- Create: `src/resstock/spark_session.py`, `tests/conftest.py`, `tests/test_spark_session.py`

**Interfaces:**
- Produces:
  - `build_spark(app_name: str, conf: Mapping[str, str] | None = None) -> SparkSession`. When the effective master starts with `spark://`, it sets `spark.driver.host = socket.gethostname()`; otherwise it leaves the conf untouched.
  - The pytest fixture `spark` (session scope): master `local[2]`, `spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`, the Iceberg SQL extensions, catalog `lake` with `type=hadoop` and a warehouse in a tmp dir, `spark.sql.session.timeZone=UTC`, `spark.sql.shuffle.partitions=4`.
  - The fixture `settings`: `Settings` with `raw_root` pointing at a tmp `file://` dir, `rows_per_file=96`, `first_ts=datetime(2018,1,1,0,15)` and `last_ts=datetime(2018,1,2,0,0)` (one day).

- [ ] Write the tests:
  - `test_iceberg_roundtrip(spark)`: create `lake.scratch.t (id INT)`, insert 2 rows, `SELECT count(*)` = 2, and `lake.scratch.t.snapshots` has 1 row.
  - `test_driver_host_only_for_cluster(monkeypatch)`: `build_spark` with conf `{"spark.master": "local[1]"}` leaves `spark.driver.host` unset by us. Unit-test the helper `_cluster_conf(master: str, hostname: str) -> dict[str, str]`, which returns `{"spark.driver.host": hostname}` for `spark://…` and `{}` otherwise.
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS. The first run downloads the Iceberg jar into `~/.ivy2`, about 45 MB.
- [ ] Commit: `feat: local Spark/Iceberg session and test fixtures`

### Task 3: Download the build dependencies once, with checksums

**Concept:** reproducible builds on a slow link. Download once, verify, and cache outside Docker's layer cache.

**Files:**
- Create: `scripts/fetch_build_deps.sh`; Makefile target `deps`

**Interfaces:**
- Produces these files in `docker/spark/downloads/`:
  - `spark-4.1.4-bin-hadoop3.tgz` (573 MB), verified against `https://archive.apache.org/dist/spark/spark-4.1.4/spark-4.1.4-bin-hadoop3.tgz.sha512`
  - `iceberg-spark-runtime-4.1_2.13-1.12.0.jar`, `iceberg-aws-bundle-1.12.0.jar`, `hadoop-aws-3.4.2.jar` and `bundle-2.29.52.jar` (641 MB), each verified against Maven Central's `.sha1` file next to it

- [ ] Write the script. It skips any file that is already present and verified, and uses `curl -fL --retry 10 -C -` so interrupted downloads resume. It exits non-zero on any checksum mismatch.
- [ ] `make deps`. This takes about 15 minutes at 12 Mbps. Expected: `all checksums OK`. Running it a second time downloads nothing.
- [ ] Commit: `build: cached, checksummed Spark and jar downloads`

### Task 4: One Spark image for every container

**Concept:** the driver and the executors must share Java, Spark, the jars and the Python version.

**Files:**
- Create: `docker/spark/Dockerfile`, `docker/spark/spark-defaults.conf`

**Interfaces:**
- Produces image `resstock-spark:dev`:
  - base `python:3.12-slim-bookworm`, plus `openjdk-17-jre-headless`, `procps` and `tini`
  - Spark unpacked at `/opt/spark` (`SPARK_HOME`), with the four jars copied into `/opt/spark/jars/`
  - project deps installed with `uv export --no-dev | uv pip install --system -r -`
  - `PYTHONPATH=/opt/app/src`, `PYSPARK_PYTHON=python3`
  - `spark-defaults.conf` copied to `/opt/spark/conf/`
- `spark-defaults.conf` (exact values):

  ```properties
  spark.master                                   spark://spark-master:7077
  spark.driver.memory                            2g
  spark.executor.memory                          3g
  spark.executor.cores                           4
  spark.sql.shuffle.partitions                   64
  spark.sql.session.timeZone                     UTC
  spark.eventLog.enabled                         true
  spark.eventLog.dir                             file:///opt/spark-events
  spark.history.fs.logDirectory                  file:///opt/spark-events
  spark.sql.extensions                           org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
  spark.sql.catalog.lake                         org.apache.iceberg.spark.SparkCatalog
  spark.sql.catalog.lake.type                    rest
  spark.sql.catalog.lake.uri                     http://lakekeeper:8181/catalog
  spark.sql.catalog.lake.warehouse               resstock
  spark.sql.catalog.lake.io-impl                 org.apache.iceberg.aws.s3.S3FileIO
  spark.sql.catalog.lake.s3.endpoint             http://seaweedfs:8333
  spark.sql.catalog.lake.s3.path-style-access    true
  spark.sql.defaultCatalog                       lake
  spark.hadoop.fs.s3a.endpoint                   http://seaweedfs:8333
  spark.hadoop.fs.s3a.path.style.access          true
  spark.hadoop.fs.s3a.aws.credentials.provider   software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider
  ```

- [ ] Write the Dockerfile. `COPY` the files from `downloads/` and never run `curl` inside the Dockerfile. Add `make build` (`docker compose -f docker/compose.yaml build`; Task 5 creates the compose file, so for now use `docker build -t resstock-spark:dev -f docker/spark/Dockerfile .`).
- [ ] Check:
  - `docker run --rm resstock-spark:dev python -c "import pyspark,sys; print(pyspark.__version__, sys.version[:4])"` should print `4.1.4 3.12`.
  - `docker run --rm resstock-spark:dev ls /opt/spark/jars | grep -cE 'iceberg|hadoop-aws|bundle-2'` should print `4`.
- [ ] Commit: `build: shared Spark 4.1.4 image with Iceberg and S3A jars`

### Task 5: Storage and catalog services

**Concept:** an object store (SeaweedFS) is separate from the catalog (Lakekeeper), which records which files make up each table.

**Files:**
- Create: `docker/compose.yaml` (services `postgres`, `seaweedfs`, `lakekeeper-migrate`, `lakekeeper`, `bootstrap`), `docker/seaweedfs/s3.json`, `docker/postgres/init.sql`, `src/resstock/ops/bootstrap.py`, `tests/test_bootstrap.py`; Makefile targets `up`, `down`

**Interfaces:**
- Services:
  - `postgres:17`: `init.sql` creates the databases `dagster` and `lakekeeper`. `mem_limit: 512m`.
  - `chrislusf/seaweedfs:4.58`: `command: server -dir=/data -s3 -s3.port=8333 -s3.config=/etc/seaweedfs/s3.json`, volume `seaweed-data`, `mem_limit: 1g`. `s3.json` has one identity with the `.env.example` keys and the actions `Admin, Read, Write, List, Tagging`.
  - `quay.io/lakekeeper/catalog:v0.15.3`: a `migrate` one-shot, then `serve`. Env `LAKEKEEPER__PG_DATABASE_URL_READ` and `LAKEKEEPER__PG_DATABASE_URL_WRITE` = `postgresql://postgres:${POSTGRES_PASSWORD}@postgres:5432/lakekeeper`, plus `LAKEKEEPER__PG_ENCRYPTION_KEY`. Port `8181:8181`. `mem_limit: 512m`.
  - `bootstrap` (image `resstock-spark:dev`, `restart: "no"`): `python -m resstock.ops.bootstrap`.
- `bootstrap.main() -> None` is idempotent:
  1. Creates buckets `raw` and `lakehouse` if they are missing.
  2. Sends `POST /management/v1/bootstrap {"accept-terms-of-use": true}` and treats "already bootstrapped" as OK.
  3. Creates warehouse `resstock` if `GET /management/v1/warehouse` doesn't list it, with storage profile `{"type":"s3","bucket":"lakehouse","region":"us-east-1","endpoint":"http://seaweedfs:8333","path-style-access":true,"flavor":"s3-compat","sts-enabled":false}` and an access-key credential from env. Check the field names against the Swagger UI at `http://localhost:8181/swagger-ui` for v0.15.3.
- `warehouse_payload(access_key: str, secret_key: str) -> dict` is a pure function, unit-tested.

- [ ] Tests: `test_warehouse_payload_shape` checks bucket `lakehouse`, `path-style-access` true and the credential keys. `test_create_buckets_idempotent` runs with moto and calls it twice without error.
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Check: after `make up`, `docker compose -f docker/compose.yaml logs bootstrap` ends with `bootstrap OK`, and `curl -s localhost:8181/management/v1/warehouse | grep -c resstock` prints `1`. Running `docker compose run --rm bootstrap` a second time also ends with `bootstrap OK`.
- [ ] Commit: `feat: SeaweedFS, Postgres and Lakekeeper with idempotent bootstrap`

### Task 6: Spark cluster services

**Concept:** standalone cluster roles. The master schedules, workers host executors, and the History Server replays finished apps.

**Files:**
- Modify: `docker/compose.yaml` (add `spark-master`, `spark-worker`, `spark-history`, `driver`)

**Interfaces:**
- All four use image `resstock-spark:dev`, `env_file: ../.env`, mount `../src:/opt/app/src` and the named volume `spark-events:/opt/spark-events`.
  - `spark-master`: `spark-class org.apache.spark.deploy.master.Master`, port `8080:8080`, `mem_limit: 1g`.
  - `spark-worker`: `deploy.replicas: 4`, env `SPARK_WORKER_CORES=4` and `SPARK_WORKER_MEMORY=4g`, `spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077`, `mem_limit: 5g`, no host ports.
  - `spark-history`: `spark-class org.apache.spark.deploy.history.HistoryServer`, port `18080:18080`, `mem_limit: 1g`.
  - `driver`: `hostname: driver`, `command: sleep infinity`, port `4040:4040`, `mem_limit: 3g`. All `make job`/`experiment` runs use this container.

- [ ] Add the services. Then check:
  - `curl -s localhost:8080/json/ | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['aliveworkers'], d['cores'], d['memory'])"` should print `4 16 16384`.
  - `curl -s localhost:18080/api/v1/applications` should print `[]`.
  - `docker stats --no-stream` should show a total under 6 GB at idle.
- [ ] Commit: `feat: Spark standalone cluster, history server and driver container`

### Task 7: Smoke test, the end-to-end proof that the stack works

**Concept:** client-mode driver networking (the workers connect back to `driver`). Iceberg's S3FileIO handles tables; Hadoop S3A handles plain files.

**Files:**
- Create: `src/resstock/ops/smoke.py`, `docs/adr/0003-lakekeeper-rest-catalog.md`, `docs/adr/0006-versions.md`; Makefile target `smoke`

**Interfaces:**
- `smoke.main()`:
  1. Uploads a 3-row parquet to `s3://raw/smoke/one.parquet` with boto3.
  2. Creates `lake.scratch.smoke (id INT, ts TIMESTAMP_NTZ)`, inserts 3 rows and reads the count back.
  3. Reads `s3a://raw/smoke/one.parquet` and checks the count.
  4. Prints `SMOKE OK iceberg=3 s3a=3`.
- `make smoke` = `docker compose -f docker/compose.yaml exec driver /opt/spark/bin/spark-submit /opt/app/src/resstock/ops/smoke.py`

- [ ] Implement and run `make smoke`. Expected: `SMOKE OK iceberg=3 s3a=3`. The Spark master UI shows a completed app that ran on 4 executors, and `localhost:18080` lists it.
- [ ] If Iceberg writes fail with a request-signing error, switch the warehouse off remote signing so that S3FileIO uses the `AWS_*` env credentials. Record which mode worked in ADR-0003. If SeaweedFS itself fails, switch the image to `rustfs/rustfs:1.1.0` (the spec's fallback) and record that.
- [ ] Write ADR-0003, which covers why Lakekeeper over Polaris or the test fixture, and the signing mode. Write ADR-0006, which covers why Spark 4.1.4 rather than 4.3 (no Iceberg runtime) and Python 3.12 everywhere. Use the template: Context / Decision / Consequences, at most 20 lines each.
- [ ] Commit: `feat: end-to-end smoke test (Iceberg REST + SeaweedFS + S3A)`

## Phase B: Fetch

### Task 8: Object keys from the manifest

**Concept:** don't hand-build keys. The release writes upgrade IDs in several different ways (manifest known issue `upgrade-id-rendering-inconsistent`).

**Files:**
- Create: `src/resstock/keys.py`, `tests/fixtures/manifest_excerpt.json` (the `timeseries_individual_buildings` and `metadata_and_annual_results` entries copied verbatim from the release `manifest.json`), `tests/test_keys.py`

**Interfaces:**
- Produces:
  - `load_templates(manifest: dict) -> dict[str, str]`: directory name → `key_template`.
  - `timeseries_key(templates: dict[str, str], bldg_id: int, upgrade: int, state: str) -> str`: the template is `timeseries_individual_buildings/by_state/upgrade={upgrade}/state={STATE}/{bldg_id}-{upgrade}.parquet`.
  - `metadata_key(templates: dict[str, str], upgrade: int, state: str) -> str`: takes the manifest's csv template and swaps `/csv/` → `/parquet/` and `.csv.gz` → `.parquet`.
  - `MANIFEST_KEY = "manifest.json"`
  - `read_manifest(spark: SparkSession, settings: Settings) -> dict`: `json.loads` of `spark.read.text(settings.raw_uri(MANIFEST_KEY), wholetext=True).first()[0]`. It works for both `s3a://` and test `file://` roots. The Spark jobs use this.

- [ ] Tests:
  - `test_timeseries_key_upgrade0`: `timeseries_key(t, 857, 0, "VT") == "timeseries_individual_buildings/by_state/upgrade=0/state=VT/857-0.parquet"`
  - `test_timeseries_key_upgrade4`: ends with `/upgrade=4/state=VT/857-4.parquet`
  - `test_metadata_key`: `metadata_key(t, 0, "VT") == "metadata_and_annual_results/by_state/full/parquet/state=VT/VT_upgrade0.parquet"`
  - `test_missing_directory_raises_keyerror`
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: manifest-driven object keys`

### Task 9: Notes on the data

**Concept:** write down the source's conventions once, so that code and write-ups agree.

**Files:**
- Create: `docs/data-notes.md`

- [ ] Open `ResStockTechnicalReferenceGuide_2025_1.pdf` from the release root and find how timestamps are defined. Record: end of interval, no zone, and whether they are **local standard time** (confirm with a page reference).
- [ ] Record:
  - the 13 load columns: source name → silver name, as in Task 14's mapping
  - the end-of-interval rule for hours (`hour_start = date_trunc('hour', ts - 15 min)`)
  - the two manifest `affects_results` known issues and why neither touches this project (we don't use the panel-capacity columns or Maine)
- [ ] Commit: `docs: data notes (timestamps, columns, known issues)`

### Task 10: Resumable copy from public S3 to SeaweedFS

**Concept:** idempotency per file. A file that's already present with the right size is skipped, so a re-run costs nothing.

**Files:**
- Create: `src/resstock/fetch.py`, `tests/test_fetch.py`

**Interfaces:**
- Produces:
  - `FetchResult(key: str, action: Literal["copied", "skipped"], bytes: int)` (dataclass)
  - `make_source_client() -> S3Client`: `botocore.UNSIGNED`, region `us-west-2`, `retries={"max_attempts": 10, "mode": "adaptive"}`
  - `make_raw_client(settings: Settings) -> S3Client`: the endpoint and path-style addressing
  - `copy_if_needed(src, dst, src_bucket: str, src_key: str, dst_bucket: str, dst_key: str) -> FetchResult`: HEAD both; skip if the destination exists with an equal `ContentLength`; otherwise stream with `dst.upload_fileobj(src.get_object(...)["Body"], ...)`
  - `copy_many(src, dst, pairs: Iterable[tuple[str, str]], src_bucket: str, dst_bucket: str, workers: int = 4) -> list[FetchResult]`: uses a thread pool and re-raises the first error after the others finish

- [ ] Tests (moto `mock_aws`, with both buckets in one mock):
  - `test_copies_when_missing`: action `copied`, and the destination bytes equal the source bytes.
  - `test_skips_when_same_size`: a second call returns `skipped`.
  - `test_recopies_when_size_differs`: put a truncated destination object first; the result is `copied`.
  - `test_source_404_raises` (**Review Focus 4**): a missing source key raises `botocore.exceptions.ClientError` and is never reported as `skipped`.
  - `test_source_client_is_unsigned`: `make_source_client().meta.config.signature_version is botocore.UNSIGNED`.
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: resumable, size-checked raw copy`

### Task 11: Dagster definitions and raw assets

**Concept:** assets and partitions. One partition is one unit you can retry and re-run.

**Files:**
- Create: `src/resstock/orchestration/__init__.py`, `partitions.py`, `assets_raw.py`, `definitions.py`, `tests/test_orchestration_raw.py`

**Interfaces:**
- `partitions.py`:
  - `COUNTY_SLUGS: dict[str, str]` maps slug → metadata county name for all 14 counties: `addison, bennington, caledonia, chittenden, essex, franklin, grand_isle, lamoille, orange, orleans, rutland, washington, windham, windsor` → `"Addison County"` … `"Windsor County"`.
  - `county_upgrade_partitions = MultiPartitionsDefinition({"county": StaticPartitionsDefinition(sorted(COUNTY_SLUGS)), "upgrade": StaticPartitionsDefinition(["0", "4"])})`
  - `partition_args(key: MultiPartitionKey) -> tuple[str, int]` returns (county name, upgrade).
- `assets_raw.py`:
  - `raw_metadata`: key `["raw", "metadata"]`, group `raw`, pool `fetch`. Copies `manifest.json` and both metadata parquet files.
  - `raw_timeseries`: key `["raw", "timeseries"]`, partitioned, deps `raw_metadata`, pool `fetch`, `retry_policy=RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL)`. It reads that county's `bldg_id`s from the raw metadata parquet (pyarrow), renders keys with Task 8 and calls `copy_many`. Its metadata reports `copied`, `skipped` and `bytes`.
- `definitions.py`: `defs = Definitions(assets=[...])`

- [ ] Tests:
  - `test_28_partitions`: `len(county_upgrade_partitions.get_partition_keys()) == 28`
  - `test_partition_args`: `MultiPartitionKey({"county": "grand_isle", "upgrade": "4"})` → `("Grand Isle County", 4)`
  - `test_definitions_load`: `defs.resolve_all_asset_keys()` contains both raw keys
  - `test_raw_timeseries_one_partition` (moto): `materialize([raw_timeseries], partition_key=..., resources=...)` copies exactly that county's files
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: Dagster partitions and raw assets`

### Task 12: Dagster in Docker, then fetch Vermont

**Concept:** separate the code location from the daemon and webserver; pools limit how many things run at once.

**Files:**
- Create: `docker/dagster/dagster.yaml` (Postgres run, event and schedule storage on database `dagster`; `QueuedRunCoordinator`), `docker/dagster/workspace.yaml` (gRPC `dagster-code:4000`), `src/resstock/orchestration/launch_backfill.py`, `tests/test_launch_backfill.py`
- Modify: `docker/compose.yaml`, adding these services, all with image `resstock-spark:dev`, `DAGSTER_HOME=/opt/dagster`, and mounts for `../src` and `../dbt`:
  - `dagster-code`: `hostname: dagster-code`, `dbt parse … && dagster code-server start -h 0.0.0.0 -p 4000 -m resstock.orchestration.definitions`, port `4041:4040`, `mem_limit: 3g`
  - `dagster-webserver`: port `3000:3000`, `mem_limit: 1g`
  - `dagster-daemon`: `mem_limit: 512m`
- Makefile: `up` also runs `dagster instance concurrency set fetch 2` and `… set spark 1`. `fetch` = `docker compose exec dagster-code python -m resstock.orchestration.launch_backfill --groups raw`.

**Interfaces:**
- `build_launch_variables(asset_keys: list[list[str]]) -> dict`: returns `{"backfillParams": {"assetSelection": [{"path": k} for k in asset_keys], "allPartitions": True}}`
- `is_terminal(status: str) -> bool`: true unless the status is in `{"REQUESTED", "CANCELING", "FAILING"}`
- `exit_code(status: str) -> int`: 0 for `COMPLETED` or `COMPLETED_SUCCESS`, else 1
- `main(groups: list[str], url: str = "http://dagster-webserver:3000/graphql") -> int`:
  1. Selects keys from `defs.get_all_asset_specs()` by `group_name`.
  2. Sends the `launchPartitionBackfill` mutation.
  3. Polls `partitionBackfillOrError` every 30 s, printing the status.

- [ ] Tests for the three pure functions: the shape of the variables, the terminal and non-terminal statuses, and the exit codes.
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Check: after `make up`, `localhost:3000` shows the `raw` group, and the code location loads without errors.
- [ ] Run `make fetch`. This takes about 3 hours and is safe to stop and re-run. Afterwards:
  - the Dagster UI shows 28 of 28 `raw/timeseries` partitions materialized
  - a boto3 count of keys under `raw/2025/resstock_amy2018_release_1/timeseries_individual_buildings/` prints `2684`
  - a second `make fetch` reports `copied=0` on every partition
- [ ] Commit: `feat: Dagster services, pools and backfill launcher; Vermont fetched`

## Phase C: Silver

### Task 13: Iceberg table definitions

**Concept:** hidden partitioning. `bucket(8, bldg_id)` lets two tables line up for a storage-partitioned join, and `(upgrade, county)` makes a per-partition overwrite cheap.

**Files:**
- Create: `src/resstock/tables.py`, `tests/test_tables.py`

**Interfaces:**
- `LOAD_MEASURES: list[str]` (silver names, in order): `elec_total_kwh, elec_heating_kwh, elec_heating_fans_pumps_kwh, elec_heating_hp_bkup_kwh, elec_cooling_kwh, elec_cooling_fans_pumps_kwh, elec_hot_water_kwh, elec_pv_kwh, elec_net_kwh, natural_gas_total_kwh, fuel_oil_total_kwh, propane_total_kwh, site_total_kwh`
- `ensure_tables(spark: SparkSession, catalog: str = "lake") -> None`. It creates the namespaces `silver`, `gold` and `scratch`, then runs `CREATE TABLE IF NOT EXISTS` for:
  - `silver.building_dim (bldg_id BIGINT, upgrade INT, county STRING, county_gisjoin STRING, building_type STRING, sqft DOUBLE, weight DOUBLE, applicable BOOLEAN)`
  - `silver.building_type_dim (building_type STRING, family_group STRING, median_sqft DOUBLE, building_count INT)`
  - `silver.building_load_15min (bldg_id BIGINT, upgrade INT, county STRING, timestamp TIMESTAMP_NTZ, <13 measures> FLOAT) PARTITIONED BY (upgrade, county, bucket(8, bldg_id)) TBLPROPERTIES ('format-version'='2', 'write.target-file-size-bytes'='134217728')`, followed by `ALTER TABLE … WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY bldg_id, timestamp`
  - `silver.upgrade_delta_15min (bldg_id BIGINT, county STRING, timestamp TIMESTAMP_NTZ, delta_<measure> FLOAT × 13) PARTITIONED BY (county, bucket(8, bldg_id))`, with the same properties and write order

- [ ] Tests:
  - `test_ensure_tables_idempotent`: calling it twice gives no error
  - `test_load_partition_spec`: the `lake.silver.building_load_15min.partitions` metadata table's `partition` struct has the fields `upgrade, county, bldg_id_bucket`
  - `test_load_columns`: the column order is `bldg_id, upgrade, county, timestamp` plus `LOAD_MEASURES`, and `timestamp` is `TimestampNTZType`
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: Iceberg DDL for silver tables`

### Task 14: Raw-to-silver column mapping

**Concept:** select only the columns you need at read time; an NTZ timestamp is wall-clock time, not an instant.

**Files:**
- Create: `src/resstock/transforms.py`, `tests/fixtures_data.py` (builders), `tests/test_transforms.py`

**Interfaces:**
- `SOURCE_TO_SILVER: dict[str, str]`, for example `"out.electricity.total.energy_consumption..kwh": "elec_total_kwh"`. Mapping, in order:
  - `out.electricity.{total, heating, heating_fans_pumps, heating_hp_bkup, cooling, cooling_fans_pumps, hot_water, pv, net}.energy_consumption..kwh`
  - `out.natural_gas.total…`, `out.fuel_oil.total…`, `out.propane.total…` and `out.site_energy.total.energy_consumption..kwh` → `natural_gas_total_kwh`, `fuel_oil_total_kwh`, `propane_total_kwh`, `site_total_kwh`
- `to_silver_load(raw: DataFrame, upgrade: int, county: str) -> DataFrame`: returns exactly the `building_load_15min` columns, with `bldg_id` cast to BIGINT and `upgrade` and `county` added as literals
- Test builders:
  - `write_timeseries(spark, root: str, settings, bldg_ids: list[int], upgrade: int, *, value: float = 1.0) -> None`: writes one parquet per building at the `timeseries_key` path, with the source column names, `bldg_id` UINT32, 96 rows from `settings.first_ts` and 15-minute steps
  - `write_manifest(root: str, settings) -> None`: copies `tests/fixtures/manifest_excerpt.json` to `raw_uri(MANIFEST_KEY)`
  - `write_metadata(spark, root: str, settings, rows: list[dict], upgrade: int) -> None`: writes the columns `bldg_id`, `upgrade`, `weight`, `applicability`, `in.county_name`, `in.county`, `in.geometry_building_type_recs` and `in.sqft..ft2`

- [ ] Tests:
  - `test_columns_and_types`: the output schema equals the table schema from Task 13
  - `test_timestamp_is_ntz_and_unchanged` (**Review Focus 1**): with `spark.conf.set("spark.sql.session.timeZone", "Asia/Jakarta")`, the first row's timestamp is still `2018-01-01 00:15:00`. Reset the conf afterwards.
  - `test_upgrade_from_argument`: every row has `upgrade == 4` when passed 4
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: raw to silver load column mapping`

### Task 15: Data-contract checks

**Concept:** a data contract states its rules as code and returns evidence, not just pass or fail.

**Files:**
- Create: `src/resstock/checks.py`, `tests/test_checks.py`

**Interfaces:**
- `CheckResult(name: str, passed: bool, blocking: bool, metadata: dict[str, object])` (dataclass)
- Check functions:
  - `check_rows_per_building(df, expected: int) -> CheckResult`: name `rows_per_building`, blocking; metadata `bad_buildings` (up to 10 ids)
  - `check_timestamps_contiguous(df, first: datetime, last: datetime, expected: int) -> CheckResult`: name `timestamps_contiguous`, blocking; per building, min = first, max = last and distinct = expected
  - `check_unique_key(df, keys: list[str]) -> CheckResult`: name `unique_key`, blocking; metadata `duplicate_count`
  - `check_all_in_dim(df, dim, key: str = "bldg_id") -> CheckResult`: name `all_in_building_dim`, blocking; uses a left-anti join
  - `check_non_negative(df, columns: list[str]) -> CheckResult`: name `non_negative`, **warning only** (not blocking); metadata gives the negative count per column
  - `check_zero_delta(delta_all: DataFrame, non_applicable: DataFrame, columns: list[str]) -> CheckResult`: name `zero_delta_non_applicable`, blocking; the max absolute delta over the non-applicable buildings must be 0.0
- `NON_NEGATIVE_MEASURES` is `LOAD_MEASURES` minus `elec_pv_kwh` and `elec_net_kwh`.

- [ ] Tests: one pass case and one fail case per check (12 tests), each built from small in-memory DataFrames. Each fail case asserts the metadata that identifies the bad rows.
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: data-contract checks`

### Task 16: Dimension jobs and job reporting

**Concept:** the grain of a dimension, and reporting the same results either to Dagster (Pipes) or to the console.

**Files:**
- Create: `src/resstock/jobs/__init__.py`, `jobs/common.py`, `jobs/building_dim.py`, `jobs/building_type_dim.py`, `tests/test_dim_jobs.py`

**Interfaces:**
- `jobs/common.py`:
  - `JobResult(metadata: dict[str, object], checks: list[CheckResult])` (dataclass)
  - `report(result: JobResult) -> None`: if `dagster_pipes.is_dagster_pipes_process()`, it calls `report_asset_materialization(metadata=…)` and one `report_asset_check(check_name, passed, metadata)` per check; otherwise it prints a single JSON line
  - `raise_if_blocking_failed(checks: list[CheckResult]) -> None`: raises `DataContractError` naming every failed blocking check
- `building_dim.build(meta_u0: DataFrame, meta_u4: DataFrame) -> DataFrame` produces the `building_dim` schema with one row per (bldg_id, upgrade). `county` comes from `in.county_name`, `county_gisjoin` from `in.county`, `building_type` from `in.geometry_building_type_recs`, `sqft` from `in.sqft..ft2`, and `applicable` from `applicability`.
- `building_dim.run(spark, settings) -> JobResult` reads both metadata parquet files through `settings.raw_uri(metadata_key(load_templates(read_manifest(spark, settings)), …))` and writes with `writeTo(...).overwrite(lit(True))`.
- `building_type_dim.build(building_dim: DataFrame) -> DataFrame` uses upgrade-0 rows. `family_group` is:

  | building_type | family_group |
  |---|---|
  | `Single-Family Detached`, `Single-Family Attached` | `single-family` |
  | `Multi-Family with 2 - 4 Units`, `Multi-Family with 5+ Units` | `multi-family` |
  | `Mobile Home` | `mobile-home` |

  Unknown types raise an error. `median_sqft` is `percentile_approx(sqft, 0.5)`, and `building_count` is the count of buildings.
- `building_type_dim.run(spark, settings) -> JobResult`
- Each job module ends with `if __name__ == "__main__":`, which parses args, calls `build_spark`, `ensure_tables`, `run` and `report`.

- [ ] Tests:
  - `test_building_dim_grain`: 3 buildings × 2 upgrades gives 6 rows, and (bldg_id, upgrade) is unique
  - `test_building_type_family_groups`: the 5 known types map as listed
  - `test_unknown_type_raises`
  - `test_report_prints_json_outside_pipes(capsys)`
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: building and building-type dimension jobs`

### Task 17: The load job, one county × upgrade at a time

**Concept:** idempotent partition overwrite. One Iceberg commit replaces exactly one slice, or nothing at all.

**Files:**
- Create: `src/resstock/jobs/building_load.py`, `tests/test_building_load.py`

**Interfaces:**
- `building_load.run(spark, settings, county: str, upgrade: int) -> JobResult`:
  1. Reads the `bldg_id`s for (county, upgrade) from `lake.silver.building_dim`.
  2. Builds the explicit list of `raw_uri(timeseries_key(…))` paths, never a glob, and reads them with `spark.read.parquet(*paths)`.
  3. Applies `to_silver_load`.
  4. Runs the checks (rows per building, timestamps contiguous, unique on `(bldg_id, upgrade, timestamp)`, all in dim, non-negative) and calls `raise_if_blocking_failed`.
  5. Only then runs `writeTo("lake.silver.building_load_15min").overwritePartitions()`.

  Metadata: `rows`, `buildings`, `snapshot_id`.
- CLI: `--county "<name>" --upgrade <int>`

- [ ] Tests (local catalog plus fixture raw files):
  - `test_rerun_does_not_duplicate`: running the same partition twice leaves row count = buildings × 96
  - `test_other_partition_untouched`: after loading A then B, re-running A leaves B's rows and checksum unchanged
  - `test_blocking_check_failure_commits_nothing` (**Review Focus 2**): with a fixture that has a duplicated timestamp, the job raises `DataContractError`, and the table's latest `snapshot_id` is unchanged
  - `test_missing_raw_file_fails` (**Review Focus 3**): with one building's file deleted, the job raises an error (Spark's `PATH_NOT_FOUND`) and the table is unchanged
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: per-partition building load job with blocking checks`

### Task 18: The upgrade delta job

**Concept:** a large-to-large join. Join strategy is a choice, which you can see in the plan.

**Files:**
- Create: `src/resstock/jobs/upgrade_delta.py`, `tests/test_upgrade_delta.py`

**Interfaces:**
- `build_delta_df(load: DataFrame, dim: DataFrame, strategy: Literal["auto", "shuffle", "spj"] = "auto") -> DataFrame`:
  - takes the upgrade-4 rows of applicable buildings (from `dim` where `upgrade = 4 AND applicable`) and joins them to the upgrade-0 rows on `bldg_id`, `county` and `timestamp` (county is functionally dependent on bldg_id, and keeping it lets the partitions line up)
  - outputs the `upgrade_delta_15min` columns, each `delta_x = x_u4 − x_u0`
  - `"shuffle"` adds the `merge` join hint; `"auto"` and `"spj"` add none (spj relies on the session conf set in E3)
- `run(spark, settings) -> JobResult` writes with `overwrite(lit(True))`. It also computes the non-applicable deltas without writing them and runs `check_zero_delta` (blocking). Metadata: `rows`, `applicable_buildings`.

- [ ] Tests:
  - `test_delta_values`: u4 = 3.0 and u0 = 1.0 give `delta_elec_total_kwh == 2.0`
  - `test_non_applicable_excluded`: the output has only applicable bldg_ids
  - `test_shuffle_strategy_plan`: with broadcast disabled, `df._jdf.queryExecution().executedPlan().toString()` contains `SortMergeJoin`
  - `test_zero_delta_check_blocks`: a non-applicable building with differing u4 makes `run` raise
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: upgrade delta job`

### Task 19: Silver assets in Dagster, launched through Pipes

**Concept:** Dagster Pipes. The orchestrator launches `spark-submit`, and the Spark driver reports checks back to it.

**Files:**
- Create: `src/resstock/orchestration/assets_silver.py`, `tests/test_orchestration_silver.py`
- Modify: `definitions.py` (add the assets and the `PipesSubprocessClient` resource); Makefile `job` target (`docker compose exec driver /opt/spark/bin/spark-submit /opt/app/src/resstock/jobs/$(JOB).py $(ARGS)`)

**Interfaces:**
- `spark_submit_command(job: str, args: Sequence[str] = ()) -> list[str]` returns `["/opt/spark/bin/spark-submit", "/opt/app/src/resstock/jobs/" + job + ".py", *args]`.
- Assets, all with group `silver`, key prefix `silver` and pool `spark`:
  - `building_dim` (deps `raw/metadata`)
  - `building_type_dim` (deps `building_dim`)
  - `building_load_15min`: partitioned, deps `raw/timeseries` and `building_dim`, with `check_specs` for `rows_per_building, timestamps_contiguous, unique_key, all_in_building_dim, non_negative`
  - `upgrade_delta_15min`: deps `building_load_15min`, which gives an all-partitions mapping; `check_specs` for `zero_delta_non_applicable`

  Each one returns `pipes_subprocess_client.run(command=…, context=context).get_results()`.

- [ ] Tests:
  - `test_spark_submit_command`
  - `test_load_asset_check_specs`: the 5 check names are attached to `["silver", "building_load_15min"]`
  - `test_delta_depends_on_load`
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Check: `make job JOB=building_dim` prints a JSON line. Then `docker compose exec dagster-code python -m resstock.orchestration.launch_backfill --groups silver` completes, the UI shows every check green, and `SELECT count(*)` returns **94,047,360** for load and **21,584,640** for delta.
- [ ] Commit: `feat: silver assets via Dagster Pipes`

## Phase D: Gold

### Task 20: Thrift Server and the dbt project

**Concept:** the Thrift Server is a long-running Spark app that serves SQL. With dynamic allocation it keeps no executors while idle.

**Files:**
- Create: `dbt/dbt_project.yml` (project `resstock`; models `+materialized: table`, `+file_format: iceberg`; var `end_uses` = the 13 measure names without `_kwh`), `dbt/profiles.yml`, `dbt/models/sources.yml`
- Modify: `docker/compose.yaml` (add `spark-thrift`)

**Interfaces:**
- `spark-thrift`: `hostname: spark-thrift`, env `SPARK_NO_DAEMONIZE=1`, `mem_limit: 2g`. Command:

  ```text
  /opt/spark/sbin/start-thriftserver.sh
    --conf spark.dynamicAllocation.enabled=true
    --conf spark.dynamicAllocation.shuffleTracking.enabled=true
    --conf spark.dynamicAllocation.minExecutors=0
    --conf spark.dynamicAllocation.maxExecutors=4
    --conf spark.dynamicAllocation.executorIdleTimeout=60s
  ```

- `profiles.yml`: profile `resstock`, target `thrift` (`type: spark`, `method: thrift`, `host: spark-thrift`, `port: 10000`, `schema: gold`, `threads: 2`).
- `sources.yml`: source `silver` (schema `silver`) with tables `building_dim` and `building_load_15min`. Each has `meta: {dagster: {asset_key: ["silver", <table>]}}`.

- [ ] Check:
  - `docker compose exec dagster-code dbt debug --project-dir /opt/app/dbt --profiles-dir /opt/app/dbt` should end with `All checks passed!`
  - The Spark master UI shows the Thrift app holding **0 cores** after 60 s of idle.
  - If dbt fails on `SHOW TABLE EXTENDED` against the v2 catalog, record the error. dbt-spark falls back to `SHOW TABLES` for v2 catalogs, so confirm that the fallback ran.
- [ ] Commit: `feat: Spark Thrift Server and dbt project skeleton`

### Task 21: `fct_county_hourly_load`

**Concept:** the grain of a fact table and weighted aggregation. Each simulated building stands for `weight` real homes.

**Files:**
- Create: `dbt/models/gold/fct_county_hourly_load.sql`, `dbt/models/gold/schema.yml`, `dbt/tests/assert_hourly_grain_unique.sql`, `dbt/tests/assert_8760_hours.sql`, `dbt/tests/assert_represented_units_match_dim.sql`, `dbt/tests/assert_first_hour_is_midnight.sql`

**Interfaces:**
- Grain: `county × hour_start × upgrade × end_use`.
- Columns:
  - `county`, `upgrade`, `end_use` (from the `end_uses` var)
  - `hour_start TIMESTAMP_NTZ` = `date_trunc('HOUR', timestamp - INTERVAL 15 MINUTES)`
  - `weighted_kwh DOUBLE` = Σ(kwh × weight), with the weight from `building_dim` on (bldg_id, upgrade)
  - `models_used BIGINT` = count of distinct bldg_id
  - `represented_units DOUBLE` = Σ weight over distinct buildings
- Unpivot with Spark `stack()`, generated from the var by a Jinja loop.

- [ ] Tests:
  - `schema.yml`: `not_null` on all key columns; `accepted_values` for `end_use`
  - `assert_hourly_grain_unique`: no duplicate keys
  - `assert_8760_hours`: every (county, upgrade, end_use) has exactly 8,760 rows
  - `assert_represented_units_match_dim`: for one (hour, upgrade 0, `elec_total`), Σ over counties of `represented_units` is within ±1 of Σ `weight` in `building_dim` at upgrade 0 (about 340,739)
  - `assert_first_hour_is_midnight` (**Review Focus 1**): `min(hour_start) = '2018-01-01 00:00:00'` and `max(hour_start) = '2018-12-31 23:00:00'`
- [ ] `dbt build -s fct_county_hourly_load`, run in `dagster-code`. Expected: the model and all tests PASS.
- [ ] Commit: `feat: gold fct_county_hourly_load with grain and weight tests`

### Task 22: `fct_upgrade_impact_county`

**Concept:** the business answer the project carries, which is how heat pumps change electricity use.

**Files:**
- Create: `dbt/models/gold/fct_upgrade_impact_county.sql`, `dbt/tests/assert_vermont_row_is_sum.sql`
- Modify: `dbt/models/gold/schema.yml`

**Interfaces:**
- One row per county, plus `county = 'Vermont'`.
- Columns:
  - `annual_elec_kwh_baseline`, `annual_elec_kwh_upgrade`, `annual_elec_kwh_change`
  - `annual_fossil_kwh_change`: natural gas + fuel oil + propane, as upgrade − baseline
  - `peak_elec_kw_baseline`, `peak_elec_kw_upgrade`: the max hourly `elec_total` weighted kWh, which equals average kW
  - `winter_peak_kw_baseline`, `winter_peak_kw_upgrade` (Dec–Feb)
  - `summer_peak_kw_baseline`, `summer_peak_kw_upgrade` (Jun–Aug)
- Built only from `fct_county_hourly_load`. The Vermont peaks come from the statewide hourly sum, not from summing county peaks.

- [ ] Tests:
  - `unique` and `not_null` on `county`
  - `assert_vermont_row_is_sum`: the Vermont annual kWh values equal the sum of the 14 counties (±0.01%)
  - an expression test that `annual_elec_kwh_change = upgrade − baseline`
- [ ] `dbt build -s fct_upgrade_impact_county`. Expected: PASS.
- [ ] Commit: `feat: gold upgrade impact by county`

### Task 23: Gold and maintenance in Dagster, then the full backfill

**Concept:** dbt models become assets. Compaction, snapshot expiry and tags are routine table upkeep.

**Files:**
- Create: `src/resstock/jobs/maintenance.py`, `src/resstock/orchestration/assets_gold.py`, `tests/test_maintenance.py`, `tests/test_orchestration_gold.py`
- Modify: `definitions.py`; Makefile `backfill` = `launch_backfill --groups silver,gold,maintenance`

**Interfaces:**
- `maintenance.run(spark, settings, tag: str | None) -> JobResult`:
  - `CALL lake.system.rewrite_data_files(table => 'silver.building_load_15min', options => map('target-file-size-bytes','134217728'))`, and the same for `upgrade_delta_15min`
  - `CALL lake.system.expire_snapshots(table => …, older_than => now() - INTERVAL 7 DAYS, retain_last => 5)`
  - if `tag` is given, `ALTER TABLE lake.silver.building_load_15min CREATE TAG \`<tag>\``

  Metadata: files before and after per table.
- `assets_gold.py`:
  - `@dbt_assets(manifest=…)` with a translator that sets keys to `["gold", <model>]` and group `gold`
  - `silver_maintenance`: key `["maintenance", "silver"]`, group `maintenance`, pool `spark`, deps both gold models; runs maintenance through Pipes with `--tag vt-2025r1-<YYYYMMDD>`

- [ ] Tests:
  - `test_compaction_reduces_files` (local catalog): write 20 tiny appends; the file count after the run is less than before
  - `test_tag_created`: the `refs` metadata table contains the tag
  - `test_gold_keys_and_deps`: `["gold", "fct_county_hourly_load"]` depends on `["silver", "building_load_15min"]`
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Check: `make backfill` exits 0 with status `COMPLETED_SUCCESS`. The asset graph in the UI is all green; take a screenshot for the README (`docs/img/dagster-graph.png`). `docker stats --no-stream` stays under 28 GB during the load runs.
- [ ] Commit: `feat: gold dbt assets, table maintenance, full backfill green`

## Phase E: Experiments

Each experiment module `src/resstock/experiments/eNN_<slug>.py` exposes:
- `SETUPS: dict[str, dict[str, str]]`: setup name → Spark confs, passed as `--conf` on spark-submit
- `STAGED: list[str]`: the staged settings to disclose
- `REPEATS: int = 3` and `WARMUP: int = 1` (optional module constants that override the runner defaults)
- `job(spark: SparkSession, settings: Settings, setup: str) -> dict[str, object] | None`

Each run lands in `experiments/results/eNN/`, and the owner writes `docs/experiments/eNN-<slug>.md` with these sections: **Question · Setups (with every staged setting) · Results (table + screenshots in `docs/experiments/img/`) · What happened and why · What I'd do in production**. The conclusions are always the owner's own words.

### Task 24: Experiment harness

**Concept:** fair measurement. Change one setting at a time, repeat each run, report the median, and refuse to run on a busy cluster.

**Files:**
- Create: `src/resstock/experiments/__init__.py`, `runner.py`, `submit.py`, `metrics.py`, `tests/test_metrics.py`, `tests/test_runner.py`, `tests/fixtures/history/` (hand-written minimal History Server responses: `application.json`, `stages.json`, `task_summary.json`); Makefile `experiment` = `uv run python -m resstock.experiments.runner $(NAME)`

**Interfaces:**
- `submit.py` takes `eid` and `--setup`. It imports the module, runs `job`, and prints a single JSON line `{"app_id": …, "setup": …, "extra": …}`.
- `metrics.py`:
  - `StageMetrics(stage_id, attempt_id, num_tasks, num_failed_tasks, input_bytes, shuffle_read_bytes, shuffle_write_bytes, memory_spilled_bytes, disk_spilled_bytes, executor_run_time_ms)`: parsed from the History Server fields `stageId, attemptId, numTasks, numFailedTasks, inputBytes, shuffleReadBytes, shuffleWriteBytes, memoryBytesSpilled, diskBytesSpilled, executorRunTime`
  - `parse_stages(js: list[dict]) -> list[StageMetrics]`
  - `fetch_app_metrics(base_url: str, app_id: str, timeout_s: int = 120) -> dict`: polls `/api/v1/applications/{id}` until `attempts[0].completed`; returns `duration_ms`, `stages` and per-stage `task_quantiles` from `/stages/{sid}/{attempt}/taskSummary?quantiles=0.5,0.95,1.0`
  - `summarize(records: list[dict]) -> str`: a markdown table of medians per setup (duration, total input, shuffle read/write, spill, failed tasks, max/median task time of the longest stage)
- `runner.py`:
  - `assert_cluster_idle(master_json: dict) -> None`: raises `ClusterBusy` if any entry in `activeapps` has `cores > 0`. The idle Thrift app holds 0 cores.
  - `run_experiment(eid: str, repeats: int | None = None, warmup: int = 1, setups: list[str] | None = None) -> Path`. For each setup and repeat, it:
    1. Checks the cluster is idle, using `localhost:8080/json/`.
    2. Runs `docker compose -f docker/compose.yaml exec -T driver /opt/spark/bin/spark-submit --conf k=v … /opt/app/src/resstock/experiments/submit.py <eid> --setup <s>`, with hooks `before_setup` and `during(proc)` taken from `HOOKS[eid]` if present.
    3. Parses the JSON line, calls `fetch_app_metrics("http://localhost:18080", …)` and saves `results/<eid>/<setup>-<n>.json`.

    Warm-up runs are discarded. At the end it writes `summary.md`, followed by the `STAGED` list.

- [ ] Tests:
  - `test_parse_stages` (fixture)
  - `test_summarize_uses_median`: durations 1, 9 and 5 give 5
  - `test_cluster_idle_ok_with_zero_core_app`
  - `test_cluster_busy_raises` (**Review Focus 5**): an app with `cores: 4` raises `ClusterBusy`
  - `test_submit_prints_one_json_line`, using a fake module with a stub `job`
- [ ] Run. Expected: FAIL. Implement. Run again. Expected: PASS.
- [ ] Commit: `feat: experiment harness with history-server metrics`

### Task 25: E7, how a job gets split (do this first, because it teaches you to read the UI)

- Module `e07_job_anatomy.py`:
  - `SETUPS = {"default": {}}`, `REPEATS = 1`
  - `job`: the hourly county electricity total from `building_load_15min` (filter `upgrade = 0`, group by `county, date_trunc('hour', timestamp - INTERVAL 15 MINUTES)`, sum `elec_total_kwh`), then `orderBy` and `collect()`
- [ ] `make experiment NAME=e07`. Expected: `summary.md` lists at least 2 stages, with a stage split at the shuffle.
- [ ] Take screenshots from `localhost:18080`: the Jobs page, the stage DAG, the event timeline and the Executors tab. Annotate them: driver → job → stages split at the `Exchange` → tasks = partitions → 4 executors.
- [ ] Write `docs/experiments/e07-job-anatomy.md`. Commit: `exp: E7 job anatomy`

### Task 26: E1, reading many small files

- Module `e01_small_files.py`:
  - `SETUPS`:
    - `raw_default`: `{}`
    - `raw_file_per_task`: `{"spark.sql.files.openCostInBytes": "134217728"}`
    - `iceberg_silver`: `{}`
  - `job`: the raw setups read `settings.raw_uri("timeseries_individual_buildings/by_state/upgrade=*/state=VT/*.parquet")` (2,684 files, including the S3A listing cost); `iceberg_silver` reads `lake.silver.building_load_15min`. Each computes `sum(elec_total_kwh)` (the source column name for raw). Return `{"input_files": …}` from `inputFiles()`.
  - `STAGED`: `openCostInBytes=128 MB forces one file per task`
- [ ] Unit test `test_e01_setups_differ_only_in_one_conf`.
- [ ] Run, write `e01-small-files.md` (task count vs run time vs scheduler delay). Commit: `exp: E1 small files`

### Task 27: E2, reading only what you need

- Module `e02_column_pruning.py`:
  - `SETUPS = {"all_columns": {}, "needed_columns": {}}`
  - `job` reads the raw glob. `all_columns` runs `df.write.format("noop").mode("overwrite").save()` so that all 192 columns are actually read. `needed_columns` first selects the 13 source columns plus `bldg_id` and `timestamp`.
- [ ] Unit test `test_needed_columns_read_schema`: on fixture files, the plan's `ReadSchema` lists exactly 15 fields.
- [ ] Run, then write the results up. The write-up should also explain why `select("*").count()` would *not* read every column: the optimizer prunes columns it doesn't need. Commit: `exp: E2 column pruning`

### Task 28: E3, join strategies

- Module `e03_join_strategies.py`, `SETUPS`:
  - `dim_shuffle`: `{"spark.sql.autoBroadcastJoinThreshold": "-1"}`, the u0 load ⋈ `building_dim` on `bldg_id`
  - `dim_broadcast`: `{}`, the same join
  - `delta_shuffle`: `{"spark.sql.sources.v2.bucketing.enabled": "false"}`, `build_delta_df(strategy="shuffle")`
  - `delta_spj`:

    ```text
    spark.sql.sources.v2.bucketing.enabled=true
    spark.sql.sources.v2.bucketing.pushPartValues.enabled=true
    spark.sql.requireAllClusterKeysForCoPartition=false
    spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled=true
    spark.sql.iceberg.planning.preserve-data-grouping=true
    ```

    with `build_delta_df(strategy="spj")`

  All four write to `noop`. Return `{"plan": <explain formatted text>}`.
- `STAGED`: `broadcast disabled in dim_shuffle`
- [ ] Unit tests on fixtures: `dim_broadcast` → `BroadcastHashJoin`; `dim_shuffle` → `SortMergeJoin`.
- [ ] Run. Success for `delta_spj` means no `Exchange` on either join side in the saved plan. If an `Exchange` remains, the write-up names the requirement that failed, quoting the plan, and silver is **not** restructured. A correctly explained negative result still counts.
- [ ] Write `e03-join-strategies.md`. Commit: `exp: E3 join strategies`

### Task 29: E4, skew

- Module `e04_skew.py`:
  - `job`: the u0 load ⋈ `broadcast(building_dim[bldg_id, building_type])`, then ⋈ `building_type_dim` on `building_type`, then group by `family_group` and sum `elec_total_kwh`, then `collect()`
  - `SETUPS`:
    - `aqe_skew_off`: `{"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.skewJoin.enabled": "false"}`
    - `aqe_skew_on`: `{"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.skewJoin.enabled": "true"}`
    - `broadcast`: `{}`
  - `STAGED`: `join to a 5-row table with broadcast disabled`, `Single-Family Detached = 66% of rows`
- [ ] Unit test: `broadcast` gives `BroadcastHashJoin` for the type join.
- [ ] Run. Evidence: the max/median task time of the join stage, with an event-timeline screenshot for `aqe_skew_off` showing the one long task.
- [ ] The write-up includes the honest counter-case: a natural county + hour join has 122,640 keys spread evenly, so it would not skew, and the biggest county is only 2.9× the average. Commit: `exp: E4 skew`

### Task 30: E5, writing good files and compaction

- Module `e05_file_layout.py`:
  - `SETUPS = {"unplanned": {}, "planned": {}, "compacted": {}}`
  - `job` writes the u0 rows of 3 counties (Chittenden, Windsor, Essex) to `lake.scratch.e05_<setup>`:
    - `unplanned`: no partition spec, `repartition(400)`
    - `planned`: the `building_load_15min` DDL and properties
    - `compacted`: `unplanned` followed by `rewrite_data_files`
  - It returns `{"files": n, "min_mb", "median_mb", "max_mb"}` from the table's `.files` metadata table, plus the timing of a one-county read.
- [ ] Run, write `e05-file-layout.md`. Commit: `exp: E5 file layout and compaction`

### Task 31: E6, Iceberg table history

- Module `e06_table_history.py`:
  - `SETUPS = {"history": {}}`, `REPEATS = 1`
  - `job`:
    1. Records the current snapshot of `building_load_15min`.
    2. Re-runs `building_load.run` for (`Essex County`, 0).
    3. Shows both snapshots in `.snapshots`.
    4. Queries `sum(elec_total_kwh)` with `VERSION AS OF <old>` and on the current table (the values match, but the snapshot ids differ).
    5. Creates tag `e06-demo`.

    It returns the ids and the sums.
- [ ] Run, write `e06-table-history.md` with the snapshot and refs tables. Commit: `exp: E6 Iceberg history`

### Task 32: E8, partitions equal parallelism

- Module `e08_partitions.py`:
  - `job`: E7's aggregation written to `noop`
  - `SETUPS`: `p4`, `p40` and `p2000`, each `{"spark.sql.shuffle.partitions": N, "spark.sql.adaptive.coalescePartitions.enabled": "false"}`
  - `STAGED`: `AQE partition coalescing disabled`
- [ ] Run, write `e08-partitions.md` with task-timeline screenshots. The point: 16 cores make 4 partitions leave 12 idle, while 2,000 partitions are mostly scheduling overhead. Commit: `exp: E8 partitions`

### Task 33: E9, adding workers

- Module `e09_scaling.py`:
  - `SETUPS = {"w1": {}, "w2": {}, "w4": {}}`
  - `job`: `build_delta_df(strategy="shuffle")` written to `noop`
- Runner helper `workers_for_setup(setup: str) -> int` parses `"w2"` → 2. `HOOKS["e09"].before_setup(s)` runs `docker compose -f docker/compose.yaml up -d --scale spark-worker=<n> --no-recreate`, then waits until `aliveworkers == n`. After the last setup it restores 4.
- [ ] Unit test `test_workers_for_setup`: `"w1"` gives 1, `"w4"` gives 4, and `"x"` raises `ValueError`.
- [ ] Run, write `e09-scaling.md` with a run-time-vs-workers chart (`docs/experiments/img/e09.png`, made with matplotlib from `summary` data) and an explanation of where the speed-up levels off. Commit: `exp: E9 scaling workers`

### Task 34: E10, surviving a failure

- Module `e10_failure.py`:
  - `SETUPS = {"kill_one_worker": {}}`, `REPEATS = 1`, `WARMUP = 0`
  - `job`: the same as E9
- Runner `HOOKS["e10"].during(proc)`: wait 25 s, then `docker kill $(docker compose -f docker/compose.yaml ps -q spark-worker | head -1)`. After the run, restore 4 workers.
- [ ] Run. Expected: the job completes, `num_failed_tasks > 0`, and at least one stage has attempt ≥ 1.
- [ ] Write `e10-failure.md`. The explanation: the lost executor took its shuffle files with it (there is no external shuffle service), which caused `FetchFailed`, so Spark recomputed the parent stage from lineage. Commit: `exp: E10 worker failure`

### Task 35: E11, memory pressure

- Module `e11_memory.py`:
  - `job`: on all load rows, `row_number()` over `(bldg_id, upgrade, to_date(timestamp))` ordered by `elec_total_kwh` desc, keeping rank 1 (the daily peak per building), written to `noop`
  - `SETUPS`: `m1g`, `m2g` and `m4g`, each `{"spark.executor.memory": "<1g|2g|4g>"}`
  - `STAGED`: `executors far smaller than the data, to force spill`
- [ ] Run, write `e11-memory.md`: spill (memory and disk) and run time per setup, and why spill appears when 4 tasks share about (heap − 300 MB) × 0.6. Commit: `exp: E11 memory pressure`

## Phase F: Packaging

### Task 36: CI

**Files:**
- Create: `.github/workflows/ci.yml`

**Interfaces:** it runs on push and pull requests, with three jobs:
- `lint`: `uv run ruff check . && uv run ruff format --check .`
- `test`: `actions/setup-java` with Temurin 17, `uv sync`, `uv run pytest -q`
- `dbt-parse`: `uv run dbt parse --project-dir dbt --profiles-dir dbt` (needs no connection), plus `docker compose -f docker/compose.yaml config -q`

- [ ] Push the branch. Expected: all 3 jobs green on GitHub. Commit: `ci: lint, tests, dbt parse, compose config`

### Task 37: ADRs and README

**Files:**
- Create: `docs/adr/0001-seaweedfs-over-minio.md`, `0002-dagster.md`, `0004-standalone-spark-in-docker.md`, `0005-vermont-only.md`, `0007-skew-via-building-type.md`, and `README.md` (replacing the old one)

- [ ] Write the ADRs from spec §9, at most 20 lines each, in the same template as Task 7.
- [ ] Write the README with the `write-readme` skill. It covers:
  - a 5-minute recruiter path: what the project is, the architecture diagram as Mermaid, and an experiments table linking each write-up with its headline number
  - the engineer path: prerequisites (Docker with WSL integration, Java 17, uv), then `make deps build up smoke fetch backfill`, then `make experiment NAME=e07`
- [ ] Check: a fresh `git clone` into a temp dir, followed by `make deps build up smoke`, succeeds. The `deps` step re-downloads, so allow about 15 minutes.
- [ ] Commit: `docs: ADRs and README`. Merging into `main` is the owner's decision.
