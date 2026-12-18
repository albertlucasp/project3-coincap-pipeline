# Public mobility and transportation datasets that genuinely need Spark (as of 2026-12-18)

Research-environment note: this session's network blocked direct fetches of nyc.gov, the TLC CloudFront file host (d37ci6vzurychx.cloudfront.net), data.cityofchicago.org, openskynetwork.github.io, clickhouse.com, tech.marksblogg.com and uwekorn.com. Facts from those sites below come from search-result snippets of those pages, not full-page reads. One figure (Citi Bike bucket sizes) was measured directly by listing the public S3 bucket on 2026-12-18. Anything without a source is in Inferences (labelled as an estimate) or in Gaps.

## 1. NYC TLC trip records: size, layout, schema drift, single-node limits, and joinable NYC datasets

### Takeaway
Full-history NYC TLC (yellow + green + FHV + FHVHV, 2009 to 2026) is roughly 3.5 to 4.5 billion trips and on the order of 100+ GB of Parquet (estimate), with FHVHV (Uber/Lyft) adding about 20M rows a month. Row count alone does not force Spark. Published benchmarks show DuckDB scanning and aggregating 1.1B taxi rows in about a second on one desktop machine, and beating Spark local mode on ~0.9B rows. What tips it to Spark is point-level geospatial joins on the 2009 to mid-2016 lat/lon era, multi-source hourly panels with window features, unifying the schemas across years, and running all of this as an incremental production pipeline on object storage.

### Cited Findings
**Volume and coverage**
- toddwschneider/nyc-taxi-data describes the corpus as "3+ billion" NYC taxi and for-hire trips since 2009. Its import loads yellow/green (`trips`), FHV (`fhv_trips`, which includes Uber, Lyft, Via, Juno), and FHVHV (`fhvhv`), plus census tracts, taxi zone boundaries, FHV base names and Central Park daily weather. — [toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data)
- Full PostgreSQL import of that corpus "might take several hours or possibly even over a day depending on computing power." — [toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data)
- Azure Open Datasets copy (STALE, as of 2018): yellow is ~1.5B rows / 50 GB in Parquet for 2009 to 2018. — [Azure Open Datasets: yellow](https://learn.microsoft.com/en-us/azure/open-datasets/dataset-taxi-yellow)
- Azure Open Datasets (STALE, as of 2018): green is ~80M rows / 2 GB. — [Azure Open Datasets: green](https://learn.microsoft.com/en-us/azure/open-datasets/dataset-taxi-green)
- Azure Open Datasets (STALE, as of 2018): FHV is ~500M rows / 5 GB. — [Azure Open Datasets: FHV](https://learn.microsoft.com/et-ee/azure/open-datasets/dataset-taxi-for-hire-vehicle)
- FHVHV January 2025 has ~20.4M records, the largest of the four TLC datasets compared in an OVHcloud PySpark tutorial (third-party, single month). — [OVHcloud PySpark multi-dataset tutorial](https://docs.ovhcloud.com/pl/guides/public-cloud/data-platform/tutorials-pyspark-multi-dataset.md)
- File sizes from student PySpark projects (search snippets; I did not confirm which of the two repos reported which number):
  - FHVHV 2024: 1.34 GiB for three monthly Parquet files, about 450 MB per month.
  - Yellow 2023 to 2024: 24 monthly Parquet files totalling 1.33 GB.
  - Sources: [IDS706 PySpark project A](https://github.com/tsaonetapologo/IDS706-WEEK-13-PYSPARK-DATA-PROCESSING); [IDS706 PySpark project B](https://github.com/ThomasXu2026/IDS-706-WEEK-13)
- CSV-era sizes (2019 blog, STALE, CSV not Parquet): yellow 2009 to 2019 needed 225 GB as CSV, and all vehicle types together came to 267 GB. — [Uwe Korn, "Why the NYC TLC trip record data is a nice training dataset" (2019)](https://uwekorn.com/2019/08/22/why-the-nyc-trd-is-a-nice-training-dataset.html)
- A Kaggle mirror (yellow, green, FHV) is 58.39 GB in Version 4; its year range was unclear in the snippet. — [Kaggle: NYC TLC Trip Record Data Repository](https://www.kaggle.com/datasets/salikhussaini49/nyc-tlc-trip-record-data-repository)
- 2015 yellow alone is about 146,112,989 rows. This came from a larger-than-memory DuckDB write-up; attribution is from a search snippet. — [bwlewis, DuckDB and R taxi](https://bwlewis.github.io/duckdb_and_r/taxi/taxi.html)

**Format, access and schema drift**
- TLC stores trip records as Parquet "due to the size of the datasets." Data is published monthly with a typical two-month delay. — [NYC TLC Trip Record Data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- Since 2019, high-volume FHV (HVFHV) trips are reported in a separate, more detailed dataset. Each row is one trip dispatched by a high-volume base. — [NYC TLC Trip Record Data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page); [data.gov: 2024 High Volume FHV Trip Data](https://catalog.data.gov/dataset/2024-high-volume-fhv-trip-data)
- Schema changes recorded in toddwschneider/nyc-taxi-data:
  - From July 2016, TLC stopped publishing pickup/dropoff coordinates and switched to taxi zone location IDs.
  - In May 2022, TLC switched the raw format from CSV to Parquet and replaced all historical files.
  - The same May 2022 change added HVFHV fields (passenger fares, driver pay, waiting time) going back to February 2019.
  - The old CSVs are no longer available from TLC.
  - Source: [toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data)
- Yearly HVFHV releases also appear on NYC Open Data / data.gov as separate datasets ("2019 High Volume FHV Trip Records" … "2025 High Volume FHV Trip Data"). — [data.gov 2019 HVFHV](https://catalog.data.gov/dataset/2019-high-volume-fhv-trip-records); [data.gov 2025 HVFHV](https://catalog.data.gov/dataset/2025-high-volume-fhv-trip-data)

**Single-node benchmarks (the honesty check)**
- Mark Litwintschik's "1.1 billion taxi rides" benchmark data is NYC trips from 2009 to 2015: 1.1B records, 51 columns, ~500 GB as uncompressed CSV, or 104 GB gzipped. — [tech.marksblogg.com benchmarks summary](https://tech.marksblogg.com/benchmarks.html)
- DuckDB 0.10.0 on that 1.1B-row dataset, on a single Intel Core i9-14900K desktop:
  - Benchmark queries 1 to 4 ran in 0.498 s, 0.234 s, 0.734 s and 1.334 s.
  - Import RAM peaked around 10 GB per step and ~20 GB combined.
  - The resulting DuckDB file was 113 GB.
  - Sources: [benchmarks summary](https://tech.marksblogg.com/benchmarks.html); [1.1 Billion Taxi Rides using DuckDB](https://tech.marksblogg.com/duckdb-1b-taxi-rides.html)
- DuckDB vs Spark local mode on Iceberg, 10 years of NYC yellow taxi rides:
  - ~1B rows, reduced to 0.88B after one corrupt file was removed.
  - Ran on an 8-core machine with 9 GB of memory allocated to each engine.
  - DuckDB won every query. Spark's load time was excluded, and the author notes the test does not exercise Spark's cluster strength.
  - Sources: [Medium: DuckDB vs Spark on Iceberg, 1 Billion NYC taxi rides](https://medium.com/@HumanDimension2DataEngineering/duckdb-vs-spark-on-iceberg-1-billion-nyc-taxi-rides-84d143399a25); [jaihind213/duckberg](https://github.com/jaihind213/duckberg)
- DuckDB's own CSV benchmark uses NYC taxi: 65 gzipped CSV files of 20M rows each, up to 1.8 GB per file. — [DuckDB blog, Oct 2024](https://duckdb.org/2024/10/16/driving-csv-performance-benchmarking-duckdb-with-the-nyc-taxi-dataset)

**Joinable NYC datasets**
- MTA Subway Hourly Ridership gives hourly ridership estimates by station complex and fare-payment class:
  - 2017 to 2019: data.ny.gov `t69i-h2me`.
  - 2020 to 2024: `wujg-7c2s`, CSV export at data.ny.gov/api/views/wujg-7c2s/rows.csv. Its title/slug are inconsistent ("beginning February 2022" vs "2020-2024").
  - Beginning 2025: `5wq4-mkjj`.
  - Sources: [data.gov: MTA Subway Hourly Ridership 2020-2024](https://catalog.data.gov/dataset/mta-subway-hourly-ridership-2020-2024); [2017-2019](https://catalog.data.gov/dataset/mta-subway-hourly-ridership-2017-2019); [Beginning 2025](https://catalog.data.gov/dataset/mta-subway-hourly-ridership-beginning-2025)
- An MTA Bus Hourly Ridership (2020 to 2024) dataset also exists. — [data.gov: MTA Bus Hourly Ridership](https://catalog.data.gov/dataset/mta-bus-hourly-ridership-2020-2024)
- MTA publishes "Central Business District Taxi and For-Hire Vehicle Trips: Beginning May 2019", which is relevant to congestion-pricing analysis. — [data.gov](https://catalog.data.gov/dataset/mta-central-business-district-taxi-and-for-hire-vehicle-trips-beginning-may-2019)
- Citi Bike trip history is in the public S3 bucket `s3://tripdata` (https://s3.amazonaws.com/tripdata). The researcher listed it on 2026-12-18:
  - 182 objects, 33.3 GB total of zipped CSV, covering 2013 to 2026-11.
  - NYC per-year zipped size: 2013 0.33 GB, 2016 0.44 GB, 2018 1.34 GB, 2020 0.75 GB, 2022 1.23 GB, 2023 1.60 GB, 2024 8.66 GB, 2025 8.93 GB, 2026 YTD 6.82 GB.
  - Jersey City files total 0.23 GB.
  - The ~5x jump in 2024 may reflect packaging (e.g. annual bundles plus monthly files), not ridership; not verified.
  - Source: [Citi Bike S3 bucket listing](https://s3.amazonaws.com/tripdata/index.html)

### Inferences
- **FHVHV estimate:** February 2019 to about October 2026 is ~93 months. At ~17 to 21M rows a month that is ~1.6 to 1.9B rows. At ~0.45 GB a month it is ~35 to 45 GB of Parquet. Decompressed into Arrow/Spark memory (24-ish columns at an assumed ~150 to 250 B/row) it would be ~250 to 450 GB. This is an estimate, not measured.
- **Full-history estimate:** across all four trip types, likely ~3.5 to 4.5B rows (consistent with "3+ billion") and ~100 to 130 GB of Parquet. That is far beyond 16 to 32 GB of RAM, but the published benchmarks say DuckDB/Polars handle scan-filter-aggregate on this volume out-of-core on a laptop. A 1.1B-row ~1 s result on one desktop CPU is hard to argue against.
- **Where the full history actually pushes past single-node tools:**
  - (a) Point-in-polygon spatial joins of ~1.5B+ pre-July-2016 yellow/green pickup and dropoff points to taxi zones, census tracts or H3 cells. That is ~3B point lookups, with GPS noise and (0,0) coordinates to clean.
  - (b) Building an hourly zone-level panel that joins trips with Citi Bike, subway ridership, weather, 311 and collisions, then computing lag/rolling window features partitioned by zone.
  - (c) Cross-year deduplication and schema unification. Column names, types and semantics change across 2009 to 2026, and FHV and FHVHV split in 2019.
  - (d) Re-running all of this incrementally as monthly partitions land.
  - On a laptop, Spark local mode will usually be slower than DuckDB for (a) to (c). The Spark justification is horizontal scale-out on cheap cloud workers, plus fault tolerance and concurrency, more than "it won't fit."
- **Skew:** Manhattan core zones and the JFK/LGA airport zones dominate trip counts. Zone-keyed joins and windows therefore produce skewed partitions, which is a good opportunity to showcase AQE / salting.
- **Citi Bike** (33 GB zipped CSV for 13 years) is not a Spark dataset on its own. Its station lat/lon points make it a good spatial-join partner to TLC zones.

### Gaps
- Exact current TLC row counts and Parquet byte sizes per file and year could not be measured, because the TLC CloudFront host and nyc.gov were blocked in this session. Recommend a one-off script that issues HEAD requests on `https://d37ci6vzurychx.cloudfront.net/trip-data/{type}_tripdata_{YYYY-MM}.parquet` and reads the Parquet footers for row counts.
- I did not verify the precise column-level schema drift by year: airport_fee, congestion_surcharge, the 2025 CBD congestion fee column, type changes in passenger_count and RatecodeID, and VendorID values. TLC data dictionaries (nyc.gov PDFs) were not reachable.
- I did not verify whether `s3://nyc-tlc` on AWS Open Data is still public or was deprecated.
- No sourced sizes for NYC 311, NYPD collisions, NOAA hourly weather (e.g. LCD for Central Park/JFK/LGA), or NYC events and permits.
- No source for the number of taxi zones (commonly cited as 263 plus unknowns) or for shapefile details.

## 2. Other city-scale mobility: Chicago taxi and TNP, bikeshare systems, GBFS

### Takeaway
Chicago's Transportation Network Provider (rideshare) data runs from November 2018 onward, is split into three portal datasets, and is reported at roughly 500M rows / ~100 GB of CSV for the full history (one student project's figure). That makes it a second "borderline-to-Spark" city dataset, comparable to NYC FHVHV. It carries privacy rounding: 15-minute times and census tracts that are sometimes suppressed. Chicago Taxi Trips is smaller (~70 GB on BigQuery per one source). Bikeshare histories are small on their own.

### Cited Findings
- Chicago TNP trips are published as three datasets:
  - November 2018 to December 2022.
  - 2023 to 2024.
  - 2025 onward (portal id 6dvr-xwnh).
  - Sources: [data.gov: TNP Trips 2018-2022](https://catalog.data.gov/dataset/transportation-network-providers-trips-2018-2022); [TNP Trips 2023-2024](https://catalog.data.gov/dataset/transportation-network-providers-trips-2023-2024); [TNP Trips 2025-](https://catalog.data.gov/dataset/transportation-network-providers-trips-2025)
- TNP privacy treatment: census tracts are suppressed in some cases, times are rounded to the nearest 15 minutes, fares to the nearest $2.50 and tips to the nearest $1.00. Exports are available as CSV, JSON, XML and RDF. — [data.gov: TNP Trips 2025-](https://catalog.data.gov/dataset/transportation-network-providers-trips-2025)
- TNP full-history volume figures:
  - A CS 483 project targets "every TNP trip since Nov 2018, roughly 500M rows / ~100 GB." It uses Spark (`spark-submit`) to convert the data to Parquet and joins CTA ridership, NOAA weather and Census data. — [harshsha0703/ride-or-rail](https://github.com/harshsha0703/ride-or-rail)
  - A 2020 arXiv paper reported 129 million unique TNC trips from November 2018 to its publication date. That is an earlier snapshot, and the snippet did not make clear which of these two papers it came from. — [arXiv 2011.11130](https://arxiv.org/pdf/2011.11130); [arXiv 2006.13924](https://arxiv.org/pdf/2006.13924)
  - A peer-reviewed 2026 study covered 2024 to April 2025 with ~99,288,200 trips. — [Springer: Mining Hidden Ridesharing Patterns](https://link.springer.com/article/10.1007/s42421-026-00149-5)
- Chicago Taxi Trips is split into 2013 to 2023 and 2024-onward portal datasets. — [data.gov: Taxi Trips 2013-2023](https://catalog.data.gov/dataset/taxi-trips-2013-2023); [Taxi Trips 2024-](https://catalog.data.gov/dataset/taxi-trips-2024)
- The BigQuery public table `bigquery-public-data.chicago_taxi_trips.taxi_trips` was described as "around 70GB" in a 2019 to 2020 analysis. — [alexislimsh: Chicago taxis](https://alexislimsh.github.io/chicago-taxis)
- A gist's sampling query divides by 112,860,054, implying ~113M rows in an older snapshot. — [gist gidutz](https://gist.github.com/gidutz/86c701c621e48860c8ab135df56a8076)
- Todd Schneider maintains an import/analysis repo for Chicago taxi and ride-hailing data. — [toddwschneider/chicago-taxi-data](https://github.com/toddwschneider/chicago-taxi-data)

### Inferences
- **Chicago TNP vs NYC FHVHV:** Chicago TNP (~500M rows if the student figure is right) is about a quarter to a third of NYC FHVHV's volume. Its 15-minute rounding and tract-level location make it coarser, so spatial joins are tract-to-community-area rather than point-in-polygon. The Spark argument is weaker than for NYC's lat/lon era.
- **Combined NYC + Chicago corpus:** a harmonized NYC + Chicago ride-hail/taxi corpus (~5B rows) is a defensible "multi-city, multi-schema" Spark ETL story.
- **Bikeshare:** Divvy, Capital Bikeshare and Citi Bike are each tens of GB of zipped CSV at most, judging by the Citi Bike measurement. They are useful as dimension and fact partners, not as the reason for Spark.

### Gaps
- No verified current row counts or sizes for Chicago TNP or Taxi Trips; data.cityofchicago.org was blocked in this session.
- Divvy (divvy-tripdata S3), Capital Bikeshare and GBFS archive sizes, plus their schema changes (e.g. the 2020/2021 ride_id/rideable_type schema switch), were not researched.
- BigQuery free-tier terms (query bytes per month) for the Chicago tables were not verified.

## 3. Aviation: OpenSky ADS-B, BTS On-Time / DB1B / T-100, FAA registry

### Takeaway
OpenSky's historical ADS-B database (~2 PB and 24 to 30+ trillion messages as of 2021 to 2022) is unambiguously beyond single-node tools. Access is free only for research and non-profit use, after you request it. You query it through OpenSky's own Trino cluster, filtered by `hour` partitions; bulk download is discouraged. BTS On-Time Performance (1987 to present) is small (low hundreds of millions of rows, estimated) and laptop-friendly on its own. Its value is as a join partner to trajectory data.

### Cited Findings
**OpenSky historical database**
- Access model:
  - OpenSky provides free access to its full dataset through an SQL-like interface powered by Trino and MinIO.
  - Users request access from their account's data access page, then connect with the Trino CLI once approved.
  - Commercial use should be mentioned in the access request.
  - Source: [OpenSky Trino documentation](https://openskynetwork.github.io/opensky-api/trino.html)
- Free access to the historical database "can be obtained for research and other non-profit purposes." — [R Journal: openSkies (2021)](https://journal.r-project.org/articles/RJ-2021-095/)
- Table behaviour:
  - `state_vectors_data4` has unlimited retention; other tables keep about one year.
  - The `_data4` suffix means the 4th implementation of the batch layer.
  - Queries without a partition filter (`hour`) scan the entire table.
  - The docs advise against bulk-downloading a day or more of data.
  - Source: [OpenSky Trino documentation](https://openskynetwork.github.io/opensky-api/trino.html)
- Scale:
  - "Over 24 trillion messages, taking up around 2 PB" (2021). — [ESSD 2021 paper](https://essd.copernicus.org/articles/13/357/2021/essd-13-357-2021.pdf)
  - "More than 30 trillion Mode S replies" (2022). — [OpenSky Report 2022](https://www.cs.ox.ac.uk/files/13707/OpenSky%20Report%202022.pdf)
  - Both figures are STALE and cover the whole database, not row counts for `state_vectors_data4` alone.
- Python access libraries: pyopensky, and the traffic library's documentation on querying the history DB. — [junzis/pyopensky](https://github.com/junzis/pyopensky); [traffic-viz: OpenSky DB](https://traffic-viz.github.io/data_sources/opensky_db.html)

**BTS On-Time Performance**
- BTS TranStats lists "Reporting Carrier On-Time Performance (1987-present)" in its Airline On-Time Performance database. It covers non-stop domestic flights by reporting carriers. — [TranStats Tables](https://www.transtats.bts.gov/Tables.asp?QO_VQ=EFD)
- The TranStats release page showed data through 5/2026 at the time of search. — [TranStats release info](https://www.transtats.bts.gov/releaseinfo.asp)
- Peak months (December, June to August) have "600K+ rows" according to a third-party scraper; this is not an official figure. — [Apify BTS scraper](https://apify.com/compute-edge/bts-flight-performance-scraper.md)
- The ClickHouse sample-dataset docs load BTS on-time data from monthly zip downloads (the PREZIP path); no official Parquet release was found. — [ClickHouse docs: OnTime](https://clickhouse.com/docs/get-started/sample-datasets/ontime.md)

### Inferences
- **BTS total (estimate):** ~39 years at roughly 5 to 7M flights a year is ~200 to 250M rows. That is DuckDB territory, not Spark.
- **Where Spark becomes necessary:** joining BTS flights (keys: tail number, origin/dest airport, scheduled date/time) to OpenSky state vectors (key: `icao24` 24-bit transponder address, via the FAA registry's Mode S hex code). This is a time-window range join. Reconstructing flights from state vectors means sessionizing by icao24 with gap thresholds and computing taxi-out / holding / airborne-delay segments.
- **Practical pattern:** push the heavy filter to OpenSky's Trino (by `hour` partitions and airport bounding boxes), export Parquet, then run Spark for trajectory sessionization and the join to BTS and the FAA registry.
- **Licensing:** the portfolio's legitimacy depends on OpenSky's research/non-profit terms. A personal, non-commercial portfolio project probably needs to say so explicitly in the access request (inference; terms not read in full).

### Gaps
- OpenSky's full Terms of Use and current access-approval criteria were not read (the site was blocked).
- Current `state_vectors_data4` row counts and Trino quotas were not found.
- Whether OpenSky's free Zenodo releases (e.g. flight lists, or the [EUROCONTROL PRC 2024 data challenge trajectories on 4TU](https://data.4tu.nl/datasets/8cb8484b-dbe7-4750-8b87-a5b1dbc621b4)) are large enough to justify Spark was not verified.
- Not researched: FAA aircraft registry (MASTER.txt, Mode S code hex) size and format, DB1B (10% ticket sample) and T-100 sizes, BTS column count and schema drift.

## 4. Maritime: NOAA/BOEM MarineCadastre AIS and Global Fishing Watch

### Takeaway
MarineCadastre's US AIS data has several attractive properties:
- CC0 public domain.
- Daily files for 2015 onward (zipped CSV, 1-minute filtered; newer files are Zstandard-compressed), plus experimental GeoParquet (2024 daily points; 2024 to 2025 monthly tracks) on public Azure Blob storage.
- An estimated ~70 to 120 GB compressed per year.

Multi-year trajectory reconstruction (sessionization by vessel ID (MMSI) and port-call detection) is a natural Spark workload, and multi-year raw volume likely exceeds laptop disk and RAM.

### Cited Findings
- Daily AIS records for 2015 to 2023 are "filtered to one minute and formatted in zipped, daily files for all U.S. coastal waters." — [marinecadastre.gov/ais](https://marinecadastre.gov/ais)
- The Nationwide AIS 2025 metadata notes a move to Zstandard (.zst) compression for daily download files. — [NOAA InPort: Nationwide AIS 2025](https://www.fisheries.noaa.gov/inport/item/77594)
- Formats and locations described in the MarineCadastre repo:
  - Annual bulk files from 2009 onward: older ones are geodatabase, newer ones CSV.
  - AccessAIS custom orders are capped at around 2 GB.
  - Experimental GeoParquet: 2024 daily broadcast points (`ocmgeodatastor1.blob.core.windows.net/marinecadastre/ais2024/`) and 2024 to 2025 monthly vessel tracks (`.../aistrack/`), with sentinel values and anomalies cleaned.
  - Tested with GeoPandas, GPQ, ArcGIS Pro, QGIS and DuckDB.
  - Data originates from the US Coast Guard Nationwide AIS. License is CC0 1.0. The repo is archived in favour of NOAA-OCM/ocm-marinecadastre-ais-vessel-traffic.
  - Source: [ocm-marinecadastre/ais-vessel-traffic](https://github.com/ocm-marinecadastre/ais-vessel-traffic)
- Daily csv.zst files are reported at 200 to 340 MB each. This comes from a third-party vendor page, so treat it as a weak, rough indication. — [Firecrawl: marinecadastre.gov](https://www.firecrawl.dev/alexandria/marinecadastre-gov)

### Inferences
- **Volume estimate:** 365 daily files at ~200 to 340 MB is ~70 to 120 GB compressed per year. 2015 to 2025 would be roughly ~0.8 to 1.3 TB compressed. Decompressed CSV is several times larger. Row counts are likely billions per year at 1-minute resolution across all US vessels, but this is unverified.
- **Spark-native operations:**
  - Partition by MMSI, order by BaseDateTime, use a gap threshold to split voyages.
  - Compute speed/heading deltas with `lag`.
  - Filter spoofed or impossible jumps.
  - Assign H3 cells, then do point-in-polygon port-call and anchorage detection.
  - Watch for skew: stationary vessels in ports emit huge point counts.
- **Laptop scope:** the 2024 GeoParquet daily points are a good "laptop-scale subset first, cluster later" path.

### Gaps
- Exact per-day and per-year file sizes, row counts and field schema were not retrieved. The NOAA-OCM readme files (`ais-broadcast-points-2024-readme.md`, `ais-tracks-2024-readme.md`) and InPort item 73064 should be checked.
- Global Fishing Watch data (registration and API terms, size) was not researched.
- AIS terrestrial-only coverage limits (offshore gaps) were not verified.

## 5. Transit: GTFS static and GTFS-Realtime archives; geospatial tooling (Apache Sedona, H3)

### Takeaway
No well-known continuous, public, Parquet-format GTFS-Realtime archive for a US agency was found. Transport for NSW (Australia) publishes historical GTFS and GTFS-R bundles; otherwise you build your own archive by polling feeds. For geospatial joins, Apache Sedona supports Spark-native ST_Contains joins (including a NYC taxi-zone tutorial). Sedona's own SpatialBench, however, now benchmarks single-node engines (SedonaDB, DuckDB, GeoPandas), which shows single-node spatial is competitive at modest scale factors.

### Cited Findings
- Transport for NSW publishes "Historical GTFS and GTFS Realtime" (vehicle positions, trip updates, timetables). The historical API docs require login; sample bundles are zip files. — [TfNSW Open Data: Historical GTFS and GTFS Realtime](https://opendata.transport.nsw.gov.au/dataset/historical-gtfs-and-gtfs-realtime)
- A Hugging Face dataset archives CUMTD (Champaign-Urbana) GTFS-RT vehicle positions polled every 5 seconds, covering about one week (2026-04-23 to 2026-04-29) as gzipped `.pb` files under CC-BY 4.0. Its card says no continuous public archive of CUMTD's real-time feeds exists. — [Hugging Face: dr-pod/data-dive-mtd-gtfs-rt](https://huggingface.co/datasets/dr-pod/data-dive-mtd-gtfs-rt)
- `gtfs-rt-aggregator` (PyPI) fetches GTFS-RT feeds and aggregates them into Parquet, which is tooling to build your own archive. — [PyPI: gtfs-rt-aggregator](https://pypi.org/project/gtfs-rt-aggregator/)
- A 2018 MTA developer-group thread described an hourly MTA GTFS-RT archive, but the poster reported 403 errors; current availability is unknown. — [Google Groups: MTA GTFS-Realtime Data Archive](https://groups.google.com/g/mtadeveloperresources/c/aQqS_f9oYSY)
- Apache SpatialBench is inspired by the Star Schema Benchmark and NYC taxi data. It uses synthetic data with configurable scale factors (pickup/dropoff points, zones, building footprints). — [Apache Sedona SpatialBench](https://sedona.apache.org/spatialbench/)
- A December 2025 Sedona blog reports SpatialBench SF-1 and SF-10 results for SedonaDB, DuckDB and GeoPandas on a single EC2 instance; the numbers were not visible in the snippet. — [Sedona blog: Introducing SpatialBench](https://sedona.apache.org/1.8.0/blog/2025/12/11/introducing-spatialbench-performance-benchmarks-for-spatial-database-queries/)
- Sedona documentation includes a NYC taxi trips to taxi zones join using `ST_Contains`, reading CSV from S3; it is a tutorial, not a benchmark. — [apache/sedona](https://github.com/apache/sedona)
- An academic distributed spatial-join paper uses Sedona as a baseline and notes that repeated full joins are impractical at "tens of millions of points". — [SOLAR, arXiv 2504.01292](https://arxiv.org/pdf/2504.01292)

### Inferences
- **Self-collected GTFS-RT volume:** polling one large agency's vehicle-positions feed every 15 to 30 s (thousands of vehicles) yields millions of rows a day. Months of collection reaches billions of rows.
- **The Spark job:** inferring stop arrivals means a range join of positions to GTFS `stop_times`/`shapes` by trip_id and time, plus map-matching. The catch is that you must run the collector for months first.
- **Sedona/H3 positioning:** the reason to choose Sedona over DuckDB-spatial is billion-point joins across many workers, plus spatial partitioning (KDB-tree / quad-tree) to handle skew. At NYC-zone scale (a few hundred polygons) a broadcast join of zone polygons with H3 pre-indexing is the efficient Spark pattern.

### Gaps
- Not researched: MobilityData / Transitland historical GTFS feed archives, Swiftly/agency open archives, and H3 Spark libraries (e.g. h3-pyspark or Databricks built-in H3).
- SpatialBench numeric results (which engine wins at SF-10) were not retrieved.

## 6. Laptop feasibility (Spark local mode vs DuckDB/Polars) and cloud cost

### Takeaway
The honest ranking of "does it actually exceed a 16 to 32 GB laptop with DuckDB/Polars":
- **No:** BTS On-Time, Citi Bike, MTA hourly ridership, Chicago Taxi.
- **Borderline (only for spatial, windowed or multi-source workloads):** NYC TLC full history, Chicago TNP full history.
- **Yes (raw multi-year):** MarineCadastre AIS.
- **Far beyond any laptop:** OpenSky historical database, but it is research-gated and queried on OpenSky's Trino.

All of the free sources found are free to download. OpenSky requires approval, and BigQuery copies require a GCP account.

### Cited Findings
- On ~0.88B NYC yellow rows, DuckDB beat Spark local mode on every query with 9 GB of memory each on 8 cores. — [Medium: DuckDB vs Spark on Iceberg](https://medium.com/@HumanDimension2DataEngineering/duckdb-vs-spark-on-iceberg-1-billion-nyc-taxi-rides-84d143399a25)
- DuckDB ran the 1.1B-row taxi benchmark queries in 0.23 to 1.33 s on one desktop CPU, with ~20 GB peak RAM during import. — [tech.marksblogg.com benchmarks](https://tech.marksblogg.com/benchmarks.html); [DuckDB 1.1B taxi rides post](https://tech.marksblogg.com/duckdb-1b-taxi-rides.html)
- MarineCadastre AIS GeoParquet is CC0 on public Azure Blob storage. — [ocm-marinecadastre/ais-vessel-traffic](https://github.com/ocm-marinecadastre/ais-vessel-traffic)
- OpenSky is free for research and non-profit use, accessed via its Trino with an approval step. — [OpenSky Trino docs](https://openskynetwork.github.io/opensky-api/trino.html); [R Journal](https://journal.r-project.org/articles/RJ-2021-095/)
- The Citi Bike bucket was anonymously listable and downloadable over HTTPS (researcher measurement, 2026-12-18). — [Citi Bike S3 bucket](https://s3.amazonaws.com/tripdata/index.html)
- Chicago TNP full history (~100 GB CSV) was processed with Spark in a student project. — [ride-or-rail](https://github.com/harshsha0703/ride-or-rail)

### Inferences
- **Spark local mode on a laptop:**
  - It can process NYC TLC full history in Parquet out-of-core; it is just slower than DuckDB.
  - Disk is the practical limit for AIS multi-year data (~1 TB compressed, estimated).
  - Recommended executor setup for a 32 GB laptop: driver memory ~12 to 16 GB, `spark.sql.shuffle.partitions` tuned down from 200, AQE on, Parquet with zstd. This is general Spark practice, not sourced here.
- **Cost model:**
  - TLC CloudFront, Citi Bike S3 and MarineCadastre Azure downloads cost the downloader nothing (bucket owner pays).
  - Processing in the same cloud region as the data avoids re-upload. For example, Azure for the AIS GeoParquet, AWS us-east-1 for the Citi Bike S3 bucket.
  - None of the sources found were requester-pays.
- **Justifying Spark in the portfolio:** frame it with:
  - (1) Data volume one order of magnitude above laptop RAM (TLC full history in memory, or AIS multi-year).
  - (2) Operations that are shuffle-heavy and skewed (spatial joins, wide multi-source joins, windowing).
  - (3) Production properties: incremental partitioned loads, Delta/Iceberg table maintenance, and re-processing after schema changes.
  - Avoid claiming Spark is faster than DuckDB on a single laptop; the evidence says otherwise.

### Gaps
- No sourced cloud pricing (Databricks Free Edition / Community limits, EMR Serverless, Dataproc, GCP/AWS free credits) was gathered.
- AWS Open Data Registry entries for TLC were not verified.
- The BigQuery sandbox's monthly free query quota was not verified.

## 7. Concrete multi-source project ideas that genuinely need Spark

### Takeaway
The strongest Spark-justified, fully free and openly licensed options are:
- **Idea A:** a NYC multimodal mobility lakehouse (TLC all types 2009 to 2026, plus Citi Bike, MTA hourly ridership, weather, 311 and collisions), with point-in-polygon zone assignment for the lat/lon era and hourly zone panels.
- **Idea B:** a US AIS vessel-trajectory and port-congestion pipeline (MarineCadastre, CC0).

Flight delay versus ADS-B trajectories (Idea C) is the most impressive, but it is gated by OpenSky's research-only access.

### Cited Findings
- NYC TLC corpus (3+ billion trips) with taxi zones and Central Park weather as companion data. — [toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data)
- MTA hourly subway ridership by station complex and fare class (2017 to 2019, 2020 to 2024, 2025 onward). — [data.gov MTA hourly ridership](https://catalog.data.gov/dataset/mta-subway-hourly-ridership-2020-2024)
- Citi Bike trip history: 33.3 GB of zipped CSV, 2013 to 2026. — [Citi Bike S3 bucket](https://s3.amazonaws.com/tripdata/index.html)
- Chicago TNP (~500M rows / ~100 GB) joined with CTA ridership, NOAA weather and Census using Spark. — [ride-or-rail](https://github.com/harshsha0703/ride-or-rail)
- MarineCadastre AIS: daily, 1-minute, CC0; GeoParquet for 2024 to 2025. — [ocm-marinecadastre/ais-vessel-traffic](https://github.com/ocm-marinecadastre/ais-vessel-traffic); [marinecadastre.gov/ais](https://marinecadastre.gov/ais)
- OpenSky `state_vectors_data4` (unlimited retention, `hour`-partitioned) and BTS On-Time (1987 to present). — [OpenSky Trino docs](https://openskynetwork.github.io/opensky-api/trino.html); [TranStats](https://www.transtats.bts.gov/Tables.asp?QO_VQ=EFD)

### Inferences
The ideas below are synthesized; all volumes are estimates.

- **A. NYC multimodal demand lakehouse (best fit for this user's "NYC taxi archetype")**
  - Datasets: TLC yellow, green, FHV and FHVHV (~3.5 to 4.5B rows, ~100+ GB Parquet); Citi Bike (13 yrs, 33 GB zipped CSV); MTA subway hourly ridership; NOAA hourly weather (Central Park/LGA/JFK); NYC 311; NYPD collisions; US holidays.
  - Join keys:
    - `PULocationID`/`DOLocationID` (taxi zone) and an hour bucket.
    - Pre-July-2016 trips get their zone from a lat/lon point-in-polygon join (Sedona or H3) against the taxi zone shapefile.
    - Citi Bike station lat/lon, subway station complex lat/lon, and 311/collision lat/lon map to taxi zones the same way.
    - Weather joins on station and hour.
  - Heavy operations:
    - Schema unification across ~15 years and 4 schemas (CSV-era quirks, 2016 coordinates-to-zones change, 2019 FHVHV split, new fee columns).
    - ~3B point-in-polygon lookups.
    - Dedup and outlier filtering (zero or negative fares, impossible durations, (0,0) coordinates).
    - An hourly zone × mode panel (~265 zones × ~150k hours × modes) with lag and rolling window features.
    - Skew on Manhattan and airport zones.
    - Incremental monthly loads into Delta/Iceberg partitioned by year/month/type.
  - Output: a mode-share and substitution analysis, for example ride-hail vs subway vs bike under rain, events or congestion pricing (the MTA CBD dataset supports the 2025 congestion-pricing angle).
- **B. US vessel trajectories and port congestion (most clearly beyond one laptop)**
  - Datasets: MarineCadastre AIS daily points, 2015 to 2025 (~1 TB compressed); port and anchorage polygons; NOAA weather and buoys.
  - Keys: MMSI, time; H3 cell or port polygon.
  - Heavy operations: sessionization into voyages (window by MMSI), point-in-polygon port calls, dwell-time and queue metrics, dedup of repeated broadcasts, skew from moored vessels.
  - Starts laptop-scale with 2024 GeoParquet.
- **C. Flight delay root-cause with ADS-B (research access required)**
  - Datasets: BTS On-Time (~200 to 250M rows); FAA registry (tail number to icao24 hex); OpenSky state vectors exported via Trino for selected airports and months (billions of points).
  - Keys: tail number to icao24, airport, a time window (range join).
  - Heavy operations: trajectory sessionization, holding-pattern and taxi-time detection, range joins between scheduled/actual times and observed trajectories.
- **D. Two-city ride-hail harmonization**
  - Datasets: NYC FHVHV plus Chicago TNP plus both cities' taxi data (~5B rows); join to transit ridership (MTA, CTA) and weather.
  - Showcases: cross-source schema mapping, a privacy-rounding-aware aggregation grain (15-minute / tract), and a large union-then-window pipeline.
- **Recommendation logic:** pick A if the goal is recognizability and full openness. Pick B if the goal is an undeniable "this must be Spark" volume argument. Run A with H3 and Sedona and a Delta/Iceberg lakehouse so the Spark choice is defensible on operations, not just on size.

### Gaps
- None of these ideas has been prototyped; all volumes and runtimes are estimates.
- Measured sizes still needed: TLC per-file Parquet bytes, MarineCadastre per-day bytes and rows, MTA hourly ridership row count.
- Global Fishing Watch, FAA registry, DB1B/T-100 and GBFS were not researched in this pass.
