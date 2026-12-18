# Choose Data That Genuinely Outgrows DuckDB

The free public datasets that really force Apache Spark beat a single machine through the shape of the work, not through row count. That means input bigger than a laptop's disk, giant gzipped JSON or binary files that cannot be split, flattening that multiplies rows, spatial joins with a billion rows on each side, entity resolution, or graph algorithms over billions of edges. NYC taxi data, the usual example, no longer qualifies on volume. DuckDB answers queries over 1.1 billion taxi rides in about a second on one desktop, and it beat Spark local mode on every query over 0.88 billion rows. The best fully open replacement is NREL's ResStock individual-building load profiles. Its baseline alone is **3.55 TB, 549,971 Parquet files and about 19.3 billion rows**, on an S3 bucket anyone can read anonymously, under CC BY 4.0. It joins by county and hour to NOAA's 8.3 TB GHCNh hourly weather, EIA-930 grid demand and Census geography. Second is a global wildfire-exposure pipeline that joins Overture's **2.55 billion building footprints** to about 0.55 billion NASA FIRMS fire detections using Apache Sedona. Third is a full-history NYC multimodal lakehouse, if being instantly recognisable matters more than being undeniable. Its Spark case rests on about 3 billion point-in-polygon lookups, 15 years of schema drift and hourly zone panels, not on row count. Health-insurer price-transparency files are the dataset whose format most clearly forces Spark: single JSON documents reach 1 TB, and the industry posts about a petabyte a month. They are also the hardest to collect in a tidy way. GDELT plus Binance tick data is the option that continues your crypto work. Develop on a 1–5% sample locally or on Databricks Free Edition. Then spend roughly $25–50 of AWS or GCP trial credits on full runs in the same region as the data. Publish a DuckDB baseline next to the Spark UI screenshots: that comparison, not the tool, is what proves Spark was needed. Many sizes below were measured directly from public S3 listings on 2026-12-18. Others are extrapolations and are labelled as estimates.

## Size alone stopped forcing Spark around the terabyte line

Single-node engines have moved the goalposts so far that "big" no longer means "Spark". DuckDB Labs ran the full TPC-H SF1000 suite, a database of roughly **265 GB, on a 2012 MacBook Pro with 16 GB of RAM** ([DuckDB](https://duckdb.org/2025/05/19/the-lost-decade-of-small-data)). The Ibis project ran the roughly 1 TB scale factor on a single 96 GiB MacBook Pro with DuckDB, DataFusion and Polars ([Ibis](https://ibis-project.org/posts/1tbc/)). At SF10, Polars' own vendor-run benchmark timed its streaming engine at **3.89 s, DuckDB at 5.87 s and PySpark at 120.11 s** ([Polars](https://pola.rs/posts/benchmarks/)). The clearest crossover point comes from Coiled, a Dask vendor. Its TPC-H study concluded that "no project wins", that DuckDB's inability to use several machines starts to hurt at 10+ TB, and that Dask or Spark "can easily get 5x speed increases over DuckDB at a 10x hardware cost difference". In the same work, PySpark failed 7 of 22 queries at 10 TB on an under-provisioned cluster ([Coiled](https://docs.coiled.io/blog/tpch)). Read together, the evidence says three things. A dataset under about 100 GB never makes a size-based case for Spark. Single-node tools stay competitive up to about 1 TB on disk. Spark's raw-speed wins start in the multi-terabyte range, around 10 TB.

That calibration undercuts the very example you cite. NYC taxi data earned its reputation in the CSV era. Yellow cabs alone for 2009–2019 took up **225 GB of CSV, and all vehicle types 267 GB** ([Uwe Korn](https://uwekorn.com/2019/08/22/why-the-nyc-trd-is-a-nice-training-dataset.html)). Mark Litwintschik's well-known 1.1 billion-ride benchmark started from about 500 GB of uncompressed CSV. Today DuckDB answers that benchmark's four queries in **0.23–1.33 seconds on one desktop CPU** ([tech.marksblogg.com](https://tech.marksblogg.com/benchmarks.html)). On 0.88 billion yellow-cab rows with equal memory, it beat Spark local mode on every query ([Medium](https://medium.com/@HumanDimension2DataEngineering/duckdb-vs-spark-on-iceberg-1-billion-nyc-taxi-rides-84d143399a25)). With its new spatial-join operator it joins 58 million taxi rides to 310 neighbourhood polygons in **about 30 seconds on a laptop** ([DuckDB](https://duckdb.org/2025/08/08/spatial-joins.html)). TLC's May 2022 switch from CSV to Parquet ([toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data)) removed most of what remained of the problem. "Taxi data needs Spark" is now folklore, unless the work you do on top of it is heavy.

Where single-node engines do break is specific and repeatable:

- DuckDB spills joins, aggregates, sorts and window functions to disk. Even so, a query plan with several large blocking operators can still run out of memory ([Fastero](https://fastero.com/blog/duckdb-larger-than-memory)).
- A window function over about a billion rows caused a documented out-of-memory error ([duckdb #7808](https://github.com/duckdb/duckdb/issues/7808)).
- Polars could not finish a window-function dedup on 150M rows under a 9 GiB memory cap ([engine-bench](https://github.com/firfircelik/engine-bench)).
- DuckDB was one of only two tools to finish the 50 GB join in the H2O db-benchmark ([DuckDB](https://duckdb.org/2023/11/03/db-benchmark-update)).
- Sedona's single-node SpatialBench found DuckDB hitting "scaling issues" on heavy spatial joins, though the benchmark comes from a competing project ([Apache Sedona](https://sedona.apache.org/spatialbench/single-node-benchmarks/)).
- File format matters too. A gzipped JSON file cannot be split, so one task reads all of it no matter how large it is ([Databricks Community](https://community.databricks.com/t5/data-engineering/help-converting-gz-json-to-delta-causes-massive-cpu-spikes-and/m-p/18173)).

These failure modes point to seven honest reasons to use Spark:

1. The input is larger than the laptop's disk.
2. A few huge nested or binary files have to be parsed in parallel.
3. Flattening multiplies the row count.
4. A spatial join has a billion rows on each side or is heavily skewed.
5. Fuzzy entity resolution produces candidate pairs that grow quadratically.
6. Graph algorithms iterate over billions of edges.
7. The input is split across tens of millions of tiny objects.

Production needs add an eighth: many concurrent MERGE writes into Delta or Iceberg, and stateful, exactly-once streaming. Even a 2026 blog that found DuckDB 17x faster than Spark SQL on TPC-H conceded that Spark still wins with more than one machine, with Structured Streaming, and with Delta MERGE pipelines. It is a single-author post and unaudited ([DEV Community](https://dev.to/aiexplore369zoho/duckdb-vs-spark-sql-in-2026-one-laptop-ran-tpc-h-17x-faster-than-spark-and-the-three-places-spark-1dip)).

The practical consequence is that the proof Spark was needed is a measured single-node baseline, not the dataset's headline size. A credible project runs the same logic in DuckDB or Polars and records where it spills to disk, slows down or crashes. It then shows the Spark UI before and after tuning. Two settings are worth demonstrating. AQE skew-join handling by default treats a partition as skewed only when it is both more than 5x the median size and larger than 256 MB. The broadcast-join threshold defaults to 10 MB ([Spark docs](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)).

## NYC taxi is borderline, while vessels and aircraft are not

| Dataset | Volume | Format and access | Join keys | Verdict on a 16–32 GB laptop |
|---|---|---|---|---|
| NYC TLC yellow, green, FHV, FHVHV (2009–2026) | "3+ billion" trips; est. 3.5–4.5B rows, ~100–130 GB Parquet; FHVHV ~20M rows/month | Monthly Parquet, free download, ~2-month lag | Taxi zone ID + hour; lat/lon before July 2016 | Borderline: only the spatial, panel and schema work strains it |
| Chicago TNP rideshare and taxi | TNP ~500M rows / ~100 GB CSV (student figure) | Portal CSV/JSON, privacy-rounded | Census tract, 15-minute bucket | Borderline at best |
| Citi Bike trips | 33.3 GB zipped CSV, 2013 to Nov 2026 (measured) | Anonymous S3 / HTTPS | Station lat/lon to zone, hour | Fits; join partner |
| MTA hourly subway ridership | Not measured | data.ny.gov CSV/API | Station complex, hour | Fits; join partner |
| BTS on-time performance | est. 200–250M rows since 1987 | Monthly zipped CSV | Tail number, airport, scheduled time | Fits |
| MarineCadastre AIS | est. 70–120 GB compressed per year; ~0.8–1.3 TB for 2015–2025 | Daily zipped CSV and .zst; 2024–25 GeoParquet on Azure; CC0 | Vessel ID (MMSI) + timestamp; H3 cell or port polygon | Exceeds it for multi-year work |
| OpenSky ADS-B history | >24 trillion messages, ~2 PB (2021) | OpenSky's own Trino after approval; research/non-profit only | Aircraft transponder ID (icao24) to FAA registry to tail number | Far beyond, but gated |

Full-history NYC TLC is roughly **3.5–4.5 billion trips and about 100–130 GB of Parquet** across yellow, green, FHV and high-volume FHV. That is an estimate, consistent with the "3+ billion" count in [toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data). High-volume FHV, which covers Uber and Lyft, adds about **20 million rows a month** ([OVHcloud](https://docs.ovhcloud.com/pl/guides/public-cloud/data-platform/tutorials-pyspark-multi-dataset.md)). TLC publishes monthly Parquet files with a typical two-month lag ([NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)).

The real engineering value is in the schema history. In July 2016 TLC stopped publishing coordinates and switched to taxi-zone IDs. High-volume FHV fare and driver-pay fields were backfilled to February 2019. The original CSVs are no longer available ([toddwschneider/nyc-taxi-data](https://github.com/toddwschneider/nyc-taxi-data)).

What strains one machine is the combination of several jobs:

- Assigning taxi zones by point-in-polygon for the 1.5B+ trips before July 2016. That is about 3 billion pickup and dropoff lookups, with GPS noise and (0,0) coordinates to clean.
- Unifying four schemas across 15 years.
- Building an hourly zone × mode panel (about 265 zones × about 150k hours) with lag and rolling-window features.
- Handling skew from Manhattan and the airports.
- Loading each new month incrementally with MERGE.

Be honest about the counterweight. If DuckDB's 58-million-points-in-30-seconds result scales linearly, the full 3 billion lookups would take roughly half an hour on a laptop (estimate). So NYC justifies Spark through the shape of the pipeline, fault tolerance and the ability to scale out, not through any single step a laptop cannot do.

The related NYC sources are free and keyed cleanly to taxi zones and hours:

- Citi Bike's public bucket holds **33.3 GB of zipped CSV for 2013 to November 2026**, measured by listing it ([Citi Bike S3](https://s3.amazonaws.com/tripdata/index.html)).
- MTA hourly subway ridership by station complex comes in three data.ny.gov series covering 2017 onward ([data.gov](https://catalog.data.gov/dataset/mta-subway-hourly-ridership-2020-2024)).
- MTA's counts of taxi and FHV trips in the central business district since May 2019 support a congestion-pricing angle ([data.gov](https://catalog.data.gov/dataset/mta-central-business-district-taxi-and-for-hire-vehicle-trips-beginning-may-2019)).
- NOAA's GHCNh hourly file for the Central Park station alone has 329 columns ([NOAA S3](https://noaa-ghcnh-pds.s3.amazonaws.com/hourly/access/by-year/2024/parquet/GHCNh_USW00094728_2024.parquet)).

Apache Sedona even ships a tutorial that joins NYC taxi trips to taxi zones with `ST_Contains` ([apache/sedona](https://github.com/apache/sedona)). Each companion dataset is small, but together they make a defensible multimodal lakehouse.

Chicago adds a second city but a weaker case. Its rideshare trips (Transportation Network Providers, TNP) since November 2018 are split across three portal datasets. One student project counts roughly **500 million rows / about 100 GB of CSV** for the full history ([ride-or-rail](https://github.com/harshsha0703/ride-or-rail)). But privacy rounding applies: times are rounded to 15 minutes, fares to $2.50, and census tracts are sometimes suppressed ([data.gov](https://catalog.data.gov/dataset/transportation-network-providers-trips-2025)). That turns the spatial work into simple tract-to-area equi-joins. A harmonised NYC-plus-Chicago corpus (about 5 billion rows, estimate) is a respectable multi-schema ETL variant, nothing more.

Maritime AIS (vessel position broadcasts) is the mobility dataset that really does outgrow a laptop. NOAA/BOEM MarineCadastre publishes **daily vessel positions, filtered to one per minute, for all US coastal waters** ([marinecadastre.gov](https://marinecadastre.gov/ais)) under CC0. Experimental GeoParquet is on public Azure Blob storage: daily points for 2024 and monthly tracks for 2024–2025 ([ocm-marinecadastre](https://github.com/ocm-marinecadastre/ais-vessel-traffic)). Daily files are Zstandard-compressed from 2025 ([NOAA InPort](https://www.fisheries.noaa.gov/inport/item/77594)). A vendor page puts daily files at 200–340 MB ([Firecrawl](https://www.firecrawl.dev/alexandria/marinecadastre-gov)). That implies **about 70–120 GB compressed per year and about 0.8–1.3 TB for 2015–2025**, an estimate built on weak evidence. The processing is textbook Spark window and spatial work: splitting tracks into voyages by MMSI, computing speed and heading changes with `lag`, filtering spoofed or impossible jumps, detecting port calls with H3 cells and port polygons, and handling skew from moored vessels that broadcast all day. The 2024 GeoParquet makes a natural laptop development slice.

Aviation offers the most impressive option and the least accessible one. By 2021 OpenSky's historical database held over **24 trillion messages in about 2 PB** ([ESSD](https://essd.copernicus.org/articles/13/357/2021/essd-13-357-2021.pdf)). Access is free only for research and non-profit purposes, after approval ([R Journal](https://journal.r-project.org/articles/RJ-2021-095/)). Queries run on OpenSky's own Trino cluster and must filter on the `hour` partition, and the docs discourage downloading a day or more of data ([OpenSky](https://openskynetwork.github.io/opensky-api/trino.html)). BTS on-time data since 1987 ([TranStats](https://www.transtats.bts.gov/Tables.asp?QO_VQ=EFD)) is only about 200–250M rows (estimate), which DuckDB handles on its own. Real-time transit has the same problem. The research found no continuous public archive of GTFS-Realtime feeds, and Transport for NSW's historical archive requires a login ([TfNSW](https://opendata.transport.nsw.gov.au/dataset/historical-gtfs-and-gtfs-realtime)). Building your own archive means months of polling before the Spark job has any data.

## Energy, weather and maps hold the cleanest multi-terabyte cases

| Dataset | Volume | Format and access | Join keys | Verdict |
|---|---|---|---|---|
| ResStock 2025 AMY2018, individual buildings | Baseline 3,551 GB, 549,971 files, ~19.27B rows × 192 columns; 33 upgrades (est. ~117 TB) | Parquet, anonymous S3 us-west-2, CC BY 4.0 | bldg_id, county/PUMA GISJOIN code, tract, 15-min timestamp | Exceeds laptop disk |
| NOAA GHCNh hourly | 8.3 TB total (4.4 TB of PSV by station); 2024: 6.5 GB Parquet vs 114.3 GB PSV; est. 189–232M rows per year × 329 columns | PSV + Parquet, anonymous S3, still updated | Station ID, lat/lon (nearest-station join), hour | Parsing the raw files needs Spark; one Parquet year fits |
| NOAA ISD / Global Hourly | 1.47 TB CSV | Anonymous S3; no data after 2025 | USAF-WBAN station ID, hour | Avoid as a base |
| NOAA GHCN-Daily | 33.1 GB Parquet in 810,111 objects; 38.5M rows (2024) | Anonymous S3 | Station, day | Fits; dimension table |
| ERA5 (ARCO Zarr) | ~5 PB archive; 273 variables; one global field per chunk | Zarr on GCS us-central1 | 0.25° grid cell or H3 cell + hour | Regional slices only; Dask is the native tool |
| Overture Maps 2026-12-16.0 | 625.7 GB; 2.545B buildings (277.7 GB), 356M road segments, 475M addresses, 99M places | GeoParquet (zstd), anonymous S3 us-west-2, monthly, three releases kept | id, bbox, geometry, H3 cell | Per-country work fits; global joins do not |
| OpenStreetMap planet | 96.46 GB PBF; ~124 GB weekly ORC | Anonymous S3 | OSM id, geometry | Mostly fits |
| NASA FIRMS active fire | ~548.5M detections | CSV/SHP/JSON; Earthdata login or email code | lat/lon, date | Borderline on its own |
| OpenAQ archive | 56,931 locations; est. ~24M files, ~19 GB, ~4B rows | One CSV.gz per location per day, anonymous S3 us-east-1 | lat/lon, UTC hour | Ingest needs Spark; analysis fits |
| EIA-930, EPA AQS, London smart meters | Tens to low hundreds of millions of rows | Free CSV/API; EIA-930 also as Parquet via PUDL | Balancing authority or site, hour | Fits; validation series |

NREL's ResStock is the cleanest open dataset that honestly has to be processed with Spark. The 2025 AMY2018 release stores 15-minute end-use load profiles for individual buildings under `timeseries_individual_buildings/by_state/upgrade={u}/state={STATE}/`. The **baseline (upgrade 0) alone is 549,971 Parquet files and 3,551 GB**, measured by S3 listing ([OEDI S3](https://oedi-data-lake.s3.amazonaws.com/?list-type=2&prefix=nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/timeseries_individual_buildings/by_state/upgrade=0/)). A single Vermont building file holds **35,040 rows × 192 columns**, so the baseline is **about 19.27 billion rows** (549,971 × 35,040). The release is partitioned into 33 upgrades across 51 states ([manifest](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/manifest.json)). If every upgrade is a similar size, that implies about 117 TB and 636 billion rows (estimate). The data is public-read under CC BY 4.0 from the publisher now called the National Laboratory of the Rockies ([OEDI README](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/README.md)). Every building carries county and PUMA codes in GISJOIN format, and the release includes a census-tract lookup and hourly weather files per county ([AGENT_GUIDE](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md)).

The work that forces Spark follows directly from that layout:

- Resampling 19 billion 15-minute rows to hourly.
- Summing end uses into totals.
- Rolling buildings up to county or balancing-authority hours using the sample weights.
- Joining an upgrade scenario to the baseline on `bldg_id` + timestamp, which is 19 billion rows against 19 billion.
- Coping with 550k files of about 6.5 MB each, and with skew between large states such as California and Texas and small ones such as Vermont.

Two caveats keep this honest. First, there is a real way to avoid Spark. Vermont's baseline is only 1,342 files and 8.16 GB, and NREL also publishes pre-aggregated county and PUMA profiles, so a project that uses only aggregates does not need Spark. Second, ResStock is modelled, weighted simulation output, not metered data. NREL advises basing any conclusion on at least 1,000 dwelling models and warns that upgrade IDs are not stable across releases ([AGENT_GUIDE](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md)). The manifest also flags electric-panel outputs as wrong for like-for-like HVAC replacements ([manifest](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/manifest.json)). Bandwidth decides where to compute. Downloading 3.55 TB takes about 7.9 hours at 1 Gbps and about 79 hours at 100 Mbps (estimate), so the processing belongs in us-west-2, next to the bucket.

NOAA's hourly station data is the natural weather partner, but only the new feed. The legacy ISD and Global Hourly buckets (1.47 TB of CSV, one file per station per year) stop at 2025 ([NOAA S3](https://noaa-global-hourly-pds.s3.amazonaws.com/?list-type=2&prefix=2025/)), and NCEI presents GHCNh as their replacement ([NCEI](https://ncei.noaa.gov/products/global-historical-climatology-network-hourly)). GHCNh is **8.3 TB on S3**, including 4.4 TB of pipe-delimited (PSV) files covering each station's full record. It is still being updated: 2026 Parquet files were modified on 2026-12-17 ([NOAA S3](https://noaa-ghcnh-pds.s3.amazonaws.com/?list-type=2&prefix=hourly/)). The 2024 year covers 17,338 stations in **6.5 GB of Parquet or 114.3 GB of PSV**, with an estimated 189–232 million rows a year. Each row has 329 columns, mostly a value plus its quality-code and source columns ([NOAA S3 2024](https://noaa-ghcnh-pds.s3.amazonaws.com/?list-type=2&prefix=hourly/access/by-year/2024/)). Turning the multi-terabyte PSV archive into a tidy (station, timestamp, variable, value, quality) table is real distributed ETL: parse and unpivot the wide rows, deduplicate METAR and SYNOP reports in the same hour, and resample to an hourly grid. A single year of the published Parquet is a DuckDB job. GHCN-Daily, by contrast, is a dimension table. It is 33.1 GB of Parquet with 38.5 million rows for 2024, spread over 810,111 objects of a few kilobytes each ([NOAA S3](https://noaa-ghcn-pds.s3.amazonaws.com/?list-type=2&prefix=parquet/)). That makes it a small-file compaction exercise, not a Spark case.

ERA5 reanalysis is bigger still, at about 5 PB in the underlying archive ([arco-era5](https://github.com/google-research/arco-era5)). But its ARCO Zarr copy on Google Cloud stores **one global 721 × 1440 field per chunk per hour, across 273 variables** ([.zmetadata](https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3/.zmetadata)). Extracting a time series for a point or region therefore reads every time chunk, an I/O pattern that suits xarray, Dask or Beam better than Spark. Spark comes in once the data is tabular. Hourly 2 m temperature for the continental US at 0.25° for 1940–2025 is about 18.7 billion rows (estimate), and it is cheap to join to points by grid cell and hour. Reading it from AWS compute also means crossing clouds.

Overture Maps is the strongest geospatial source for Spark. Its 2026-12-16.0 release is **625.7 GB of zstd GeoParquet in 1,036 files. It includes 2,545,042,161 building footprints (277.7 GB), 356M road segments, 475M addresses and 99M places**, partitioned Hive-style by theme and type. The bucket keeps only the last three monthly releases ([Overture S3](https://overturemaps-us-west-2.s3.amazonaws.com/?list-type=2&prefix=release/2026-12-16.0/); [release list](https://overturemaps-us-west-2.s3.amazonaws.com/?list-type=2&prefix=release/&delimiter=/)). Its bounding-box columns make per-country or per-metro work a DuckDB job. Global work is what forces Spark plus Apache Sedona: fire points against 2.5 billion polygons, nearest-road (KNN) joins for every building (2.5B against 356M), or diffing consecutive releases with a 2.5-billion-row full outer join on `id`.

NASA FIRMS supplies the other side of that join, with **548.5 million MODIS and VIIRS active-fire detections** ([ESSD preprint](https://essd.copernicus.org/preprints/essd-2026-1011/essd-2026-1011.pdf)). They download as CSV, SHP or JSON after an Earthdata login or an emailed code ([FIRMS](https://firms.modaps.eosdis.nasa.gov/download/)). Fires cluster in Africa, Siberia and Australia. That creates spatial skew which Sedona's KDB-tree and quad-tree partitioning handles and naive H3 bucketing does not. Sedona reads GeoParquet with bounding-box pruning and optimises range and distance joins automatically ([Sedona](https://sedona.apache.org/1.7.0/api/sql/Optimizer)). Its own team describes H3, supported since Sedona 1.5.0, as a fast approximation rather than a replacement for exact geometry joins ([Sedona blog](https://sedona.apache.org/1.7.2/blog/2025/09/05/should-you-use-h3-for-geospatial-analytics-a-deep-dive-with-apache-spark-and-sedona/)). Sedona can also read raw OSM PBF files ([Sedona blog](https://sedona.apache.org/1.9.1/blog/2026/07/24/openstreetmap-meet-sedona-raw-osmpbf-to-spatial-sql/)). The OSM planet is 96.46 GB of PBF on S3, with a weekly ORC copy of about 124 GB ([osm-pds](https://osm-pds.s3.amazonaws.com/?list-type=2&delimiter=/)). Google Open Buildings (about 1.8 billion footprints, [Google](https://sites.research.google/open-buildings/)) and the VIDA merge of Google and Microsoft footprints (2.58 billion, [Source Cooperative](https://source.coop/vida/google-microsoft-open-buildings)) are alternatives. Matching them against Overture is a conflation exercise in its own right.

Air quality shows a different reason to use Spark: the number of files. OpenAQ's archive is one CSV.gz per location per day across **56,931 locations** ([OpenAQ S3](https://openaq-data-archive.s3.amazonaws.com/?list-type=2&prefix=records/csv.gz/&delimiter=/); [OpenAQ docs](https://docs.openaq.org/aws/about)). From a sample, that is an estimated 24 million objects averaging under 1 KB each, about 19 GB and about 4 billion rows. Listing and opening 24 million objects one after another takes many hours. So a parallel Spark ingest followed by compaction into hourly Parquet is defensible, and after that the analysis fits in DuckDB.

The smaller energy and air datasets serve as validation series or are poor fits:

- EIA-930 hourly demand by balancing authority ([EIA](https://www.eia.gov/electricity/930-content/about.html)) is also available as Parquet via PUDL ([PUDL](https://catalystcoop-pudl.readthedocs.io/en/nightly/data_sources/eia930.html)). It fits on a laptop.
- EPA AQS hourly files ([EPA](https://aqs.epa.gov/aqsweb/airdata/FileFormats.html)) fit on a laptop.
- London's smart-meter panel of 5,567 households ([London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d)) fits on a laptop.
- ENTSO-E requires requesting a token by email ([ENTSO-E](https://transparencyplatform.zendesk.com/hc/en-us/articles/12845911031188)).
- PurpleAir's historical data now requires approval ([PurpleAir](https://community.purpleair.com/t/historical-api-endpoints-are-now-restricted/1557)).
- NREL's 500 TB WIND Toolkit is stored as HDF5/HSDS, which Spark cannot read natively ([AWS](https://aws.amazon.com/blogs/big-data/power-from-wind-open-data-on-aws/)).

Access across this family is unusually clean. Every NOAA, Overture, OEDI, OpenAQ, OSM and ARCO-ERA5 bucket above answered anonymous, unsigned requests during measurement. That rules out requester-pays, because requester-pays buckets reject anonymous calls, as Landsat's does ([USGS](https://www.usgs.gov/software/introduction-landsat-cloud-access-direct-requester-pays)). AWS Open Data datasets also charge no egress fees to whoever downloads them ([AWS Open Data FAQ](https://aws.amazon.com/opendata/faqs/)). Time and bandwidth are the real constraints, not billing.

## Nested JSON, binary feeds and graphs force Spark below a terabyte

| Dataset | Volume | Access and licence | Join keys | What forces Spark |
|---|---|---|---|---|
| Transparency in Coverage payer files | ~1 PB/month industry-wide; single files up to 1 TB | Public by federal rule; spread across insurer websites | NPI, TIN/EIN, CPT/HCPCS | Parallel parsing of huge JSON; rate × NPI explosion |
| NPPES, Part D, Open Payments | 9.8M rows × 330 columns; ~28M rows per year; 16.16M records (2024) | Free CMS downloads | NPI, ZIP | Nothing on their own; dimensions |
| GDELT 2.0 GKG | 1.18B records (2021); est. 12 TB+ | Free files; BigQuery (1 TiB/month free) | 15-min timestamp, geo codes, organisation names (fuzzy) | Exploding nested delimited fields; matching organisations to tickers |
| Binance public archive | No published total; est. multi-TB to tens of TB | Daily/monthly ZIPs under separate terms; API blocked from the US | Symbol + timestamp | Windowed features over tick data for all symbols |
| IEX HIST | 17.5 TB pcap.gz | Free, no registration; IEX terms | Symbol + date | Binary decoding and order-book rebuild |
| USAspending, FEC, PatentsView | >1.5 TB database / ~830 GB CSV; ~4 GB zip per election cycle; ~239 GB | Free | Fuzzy names, CIK/EIN | Entity resolution across sources; citation graph |
| Common Crawl | 2.16B pages, 371 TiB per crawl; host graph 3.7–9.4B edges | Free over HTTPS / S3 us-east-1 | Reversed host name, domain | Graph algorithms, text processing |
| Wikidata + pageviews + clickstream | ~1.5 TB raw JSON; pageview volume not measured | Free over HTTPS | Article title to Wikidata ID (QID) | Flattening, multi-year joins, PageRank |
| OpenAlex + Semantic Scholar | ~755 GB compressed; 2.49B citations | S3 without an AWS account; free S2 API key | DOI, ORCID, ROR | Citation graph with billions of edges |
| GH Archive | ~3.5 TB gzipped (2020 to Aug 2025) | Free; BigQuery | repo.id, actor.id | Multi-year nested JSON; degraded since Oct 2025 |
| Reddit, Amazon Reviews 2023, Criteo 1TB | 3.12 TB zst; 571.5M reviews; 4.37B rows | ToS risk; research use; CC BY-NC-SA | author/link_id; parent_asin; hashed features | Volume and NLP, but each has a legal or storytelling weakness |
| REES46, MovieLens 32M, Hacker News | 285M events; 32M ratings; 33M+ rows | Free | Not applicable | Nothing: they repeat the CoinCap problem |

Healthcare price transparency is the public dataset whose format most clearly forces Spark. Under the Transparency in Coverage rule, insurers post machine-readable files of their negotiated in-network rates. Industry-wide these total **about a petabyte a month**, partly because of "clinically implausible rates" ([Federal Register](https://www.federalregister.gov/documents/2025/12/23/2025-23693/transparency-in-coverage)). UnitedHealthcare warns that its JSON files "may contain millions of lines of data and be up to 1 terabyte" ([UHC](https://transparency-in-coverage.uhc.com/)). Ordinary JSON parsers run out of memory beyond a few gigabytes ([SumHealth](https://sumhealth.org/blog/payer-mrf-analysis/)). Databricks built a custom Spark Structured Streaming source that splits a single 150 GB file into partitions by byte offset ([Databricks](https://www.databricks.com/blog/2023/02/02/creating-health-plan-price-transparency-coverage-lakehouse.html)). The schema makes things worse. Each negotiated rate points to provider groups, and each group expands into a list of NPIs (provider IDs) per tax ID (TIN). Writing out one row per rate per NPI is a cartesian explosion into billions of rows per insurer (estimate).

The related datasets are free and keyed by NPI:

- NPPES: 9.8M providers × 330 columns, about 11.5 GB of CSV ([kaydvn](https://github.com/kaydvn/nppes-npi-cleaned-csv)).
- Medicare Part D prescribers: about 28M rows × 22 columns a year ([data.cms.gov](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug)).
- Open Payments: 16.16M records for 2024 ([CMS](https://content.govdelivery.com/accounts/USCMSMEDICAID/bulletins/3e7e25d)).

A practical scope is 2–5 insurers × 1–3 months × a subset of shoppable procedure codes. Insurer files are spread across their own websites rather than sitting in one bucket. UnitedHealthcare also later cut the usable rate data in its files, so volumes from different periods cannot be compared ([Serif Health](https://www.serifhealth.com/blog/united-healthcares-massive-walkback-on-tic-data)).

GDELT's Global Knowledge Graph (GKG) is the equivalent on the news side. By 2021 GDELT 2.0 held **1.18 billion GKG records, 564 million events and 1.73 billion mentions** ([GDELT](https://blog.gdeltproject.org/a-planetary-scale-open-dataset-just-how-big-is-gdelt-as-of-2021/)). An early snapshot put just 353M GKG records at 3.6 TB ([GDELT](https://blog.gdeltproject.org/creating-a-planetary-scale-open-dataset-just-how-big-is-gdelt/)), which extrapolates to roughly 12 TB or more today (estimate). Every GKG record packs themes, organisations, locations and tone into semicolon-delimited fields. Each entry carries a character offset that has to be stripped with a regex before the field is exploded ([GDELT](https://blog.gdeltproject.org/google-bigquery-gkg-2-0-sample-queries/amp/)), which multiplies rows 10–100x (estimate). Events and Mentions stay small enough for DuckDB. BigQuery hosts all of it, but one unfiltered GKG scan uses up the free 1 TiB monthly allowance ([BigQuery pricing](https://cloud.google.com/bigquery/pricing)). The only dedicated Spark reader, spark-gdelt, targets Spark 2.1 ([lamastex](https://github.com/lamastex/spark-gdelt)).

Market data pairs naturally with GDELT and continues your crypto work:

- **Binance** publishes trades, aggregated trades and klines for every spot and futures symbol as daily and monthly ZIPs with SHA-256 checksums. The data is governed by separate terms. Spot timestamps silently switched to **microseconds from 2025-01-01** ([binance-public-data](https://github.com/binance/binance-public-data/)). No total size is published, but tick history for all symbols is plausibly multi-TB to tens of TB (estimate). Binance's API has returned HTTP 451 to US IPs since late 2022 ([issue #200](https://github.com/binance/binance-public-data/issues/200)). Whether the static archive is also blocked from the US is unverified.
- **IEX** offers free HIST packet captures totalling **17.5 TB** across its TOPS, DEEP and DEEP+ feeds ([vargalabs](https://github.com/vargalabs/iex-download)). They need a native binary decoder ([IEX](https://iextrading.com/trading/alerts/2017/014/)).
- **SEC EDGAR**'s structured products are join hubs via CIK (the SEC company ID), not big data. companyfacts is about 1.4 GB compressed ([compoundr](https://github.com/lorenzomagni/compoundr/issues/10)), and the quarterly Financial Statement Data Sets are 60–122 MB each ([SEC](https://www.sec.gov/data/financial-statement-data-sets)).

Entity resolution and graph work justify Spark on datasets that are modest as tables. USAspending's full database exceeds **1.5 TB** ([USAspending](https://www.usaspending.gov/data/analyst-guide-download.pdf)). Its award archive is about 91 GB compressed, with 297 columns per contract row ([Hugging Face mirror](https://huggingface.co/datasets/abigailhaddad/usaspending-bulk-awards/blob/b4cd89d01244a3e5d78dd3dabef6677f98656453/README.md)), and about 830 GB uncompressed ([uspublicmoney](https://uspublicmoney.com/data-sources)). On its own that is borderline. FEC itemised contributions run about 4 GB zipped per election cycle, as pipe-delimited files with no header ([ne-fec](https://github.com/diepjustin/ne-fec)). PatentsView is about 239 GB with 151M citation rows and has moved to the USPTO Open Data Portal ([PatentsView_Snapshots](https://github.com/filipinascimento/PatentsView_Snapshots)). None of these forces Spark individually. What does force it is clustering donors, contractors and patent assignees across every cycle: blocking, Jaro-Winkler similarity and connected components, because candidate pairs grow quadratically within each block.

The web and knowledge-graph family behaves the same way:

- **Common Crawl** is the plainest cluster-only dataset: October 2026 alone is **2.16 billion pages and 371 TiB** ([Common Crawl](https://commoncrawl.org/blog/october-2026-crawl-archive-now-available)). Its slices differ, though. DuckDB can query the Parquet URL index ([Common Crawl](https://commoncrawl.org/url-index)). The host graph has **240 million nodes and 3.7 billion edges**, and 9.4 billion edges in the February–April release, so PageRank on it is a real GraphFrames job ([Common Crawl](https://www.commoncrawl.org/blog/host--and-domain-level-web-graphs-may-june-and-july-2026); [Feb–Apr](https://commoncrawl.org/blog/host--and-domain-level-web-graphs-february-march-and-april-2026)). Access is free over HTTPS, or through S3 in us-east-1 ([Common Crawl](https://commoncrawl.org/get-started)).
- **Wikidata**'s dump is about 154 GB gzipped, 102 GB as bz2 and 1.5 TB raw ([wikidata-grep](https://github.com/togatoga/wikidata-grep)). Read the bz2 version, which Spark can split. A Rust filter extracts the whole dump in about 3 hours on one machine ([WXYC](https://github.com/WXYC/wikidata-cache)). So Spark earns its place only when the flattened graph is joined to multi-year hourly pageviews, which have no API equivalent ([Wikimedia](https://lists.wikimedia.org/hyperkitty/list/analytics@lists.wikimedia.org/thread/STT7ET37VQTA5RYHZZNSSU2CU5ZD6TR4/)), and to English clickstream data (33.6M rows a month, [open-data-duck](https://github.com/nikmarch/open-data-duck/issues/519)).
- **OpenAlex** is about 755 GB compressed and can be downloaded without an AWS account ([science-as-data](https://github.com/science-as-data/openalex/issues/1); [OpenAlex](https://help.openalex.org/tutorials/download-the-snapshot/)). **Semantic Scholar** adds 2.49 billion citations behind a free API key ([Semantic Scholar](https://semanticscholar.org/product/api)). Aggregates are borderline for DuckDB; citation PageRank is not.

GH Archive used to be the obvious open-source pick. One day in 2023 was 18 GB of JSON ([DuckDB](https://duckdb.org/2023/03/03/json)), 2020 to August 2025 is about 3.5 TB compressed ([noreasontopanic](https://noreasontopanic.com/p/querying-billions-of-github-events)), and portfolio projects built on it already exist ([varunpatel11](https://github.com/varunpatel11/github-events-spark)). But on 2025-10-07 GitHub silently removed commit lists from PushEvent ([GitHub community](https://github.com/orgs/community/discussions/177111)). Since 2026-10-27 the hourly archives have held **about 3,000 events per hour, roughly 100x below normal** ([gharchive #326](https://github.com/igrigorik/gharchive.org/issues/326)). Use it only as a 2015–2025 backfill or as a data-quality case study.

The remaining large datasets each have a catch:

- **Reddit**'s 3.12 TB zstd archive for 2005–2024 ([Academic Torrents](https://academictorrents.com/details/ba051999301b109eab37d16f027b3f49ade2de13)) is big enough for Spark. But it is redistributed by third parties after Reddit's licence changes ([Wikipedia](https://en.m.wikipedia.org/wiki/Academic_Torrents)).
- **Stack Exchange** dumps now sit behind a login, with terms that forbid LLM training ([Michael Tsai](https://mjtsai.com/blog/2024/07/15/stack-overflow-changes-data-dump-process/)).
- **Amazon Reviews 2023** (571.5M reviews, about 61B tokens, [McAuley Lab](https://amazon-reviews-2023.github.io)) needs Spark only for NLP-style work.
- **Criteo 1TB** (4.37B rows, 342 GB compressed, [Criteo](https://ailab.criteo.com/download-criteo-1tb-click-logs-dataset/)) needs Spark for building ML features. But its hashed features and CC BY-NC-SA licence ([Hugging Face](https://huggingface.co/datasets/criteo/CriteoClickLogs/tree/main)) make for a thin data-engineering story.

REES46 (about 285M events, 4.6 GB compressed, [Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)), MovieLens 32M (239 MB, [GroupLens](https://grouplens.org/datasets/movielens/32m/)) and Hacker News would repeat the CoinCap problem: too small to need Spark.

## Roughly $30 of trial credits buys the decisive cluster run

Development and the proof run should happen on different platforms. Databricks retired Community Edition, which became inaccessible on 1 January 2026, and launched Free Edition on 11 June 2025 ([Databricks Community](https://community.databricks.com/t5/knowledge-sharing-hub/databricks-free-edition-the-announcement-from-data-ai-summit/td-p/129013)). Free Edition offers only serverless compute. Its quotas are not published, compute shuts down for the rest of the day when you exceed them, and outbound internet is restricted to an unpublished list of trusted domains ([Databricks](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)). It suits developing logic and demonstrating Delta, Unity Catalog and Jobs on samples. It does not suit a backfill of several hundred GB or pulling from arbitrary feeds. Kaggle and Colab run PySpark only in local mode. A docker-compose cluster on one laptop still shares that machine's RAM, so it demonstrates how Spark works but not scale.

The decisive run fits inside trial credits. New AWS accounts get $100 at sign-up plus up to $100 more, for up to six months ([AWS](https://aws.amazon.com/about-aws/whats-new/2025/07/aws-free-tier-credits-month-free-plan/)). EMR Serverless costs roughly **$0.0526 per vCPU-hour plus $0.0058 per GB-hour** ([Onehouse](https://www.onehouse.ai/blog/amazon-emr-pricing)). AWS's own 3 TB TPC-DS run on EMR Serverless cost **$24.28** in total ([AWS Big Data Blog](https://aws.amazon.com/blogs/big-data/reducing-costs-for-shuffle-heavy-apache-spark-workloads-with-serverless-storage-for-amazon-emr-serverless)). A single scan, join and aggregate pass over 1 TB, using about 100 vCPU-hours and 400 GB-hours, works out to about $8 (estimate). A pass over the ResStock baseline therefore lands around $25–40 (estimate).

The other clouds have comparable options:

- Google's Managed Service for Apache Spark (formerly Dataproc) bills its serverless mode at $0.06 per DCU-hour ([Google Cloud](https://cloud.google.com/dataproc-serverless/pricing)). New accounts get a $300, 90-day trial ([datastorage.com](https://datastorage.com/articles/the-2026-guide-to-cloud-free-tiers-and-credits-compute-storage-and-gpu/)).
- BigQuery's first TiB of queries each month is free, then $6.25/TiB ([BigQuery](https://cloud.google.com/bigquery/pricing)). That makes it the right place to pre-filter GDELT or PyPI rather than export them whole.
- Microsoft Fabric's 60-day trial includes F64 capacity, about 128 Spark vCores ([Microsoft Learn](https://learn.microsoft.com/en-us/fabric/data-engineering/spark-best-practices-capacity-planning)).

The cost trap is egress. Open Data buckets charge downloaders nothing ([AWS](https://aws.amazon.com/opendata/faqs/)). But copying data out of a cloud through your own account costs about $0.09/GB after the first 100 GB a month, or about $90/TB ([egresscost.com](https://egresscost.com/aws/)). Run compute in the bucket's region:

- us-west-2 for Overture and OEDI (ResStock).
- us-east-1 for NOAA, OpenAQ, OSM and Common Crawl.
- Azure for the AIS GeoParquet.
- GCP us-central1 for ARCO-ERA5.

A streaming leg shows production skill, but it does not show scale. The usable free feeds are:

- **Bluesky Jetstream**: around 400 events/s according to one project's README ([vgi-bluesky](https://github.com/Query-farm/vgi-bluesky)), and about 18 GB/day against 232 GB/day for the raw firehose ([Jaz's blog](https://jazco.dev/2024/09/24/jetstream/)).
- **Helsinki HSL high-frequency positioning**: about one message per second per vehicle over MQTT ([Digitransit](https://digitransit.fi/en/developers/apis/5-realtime-api/vehicle-positions/high-frequency-positioning/)), roughly 800 messages/s network-wide by one community measurement ([helsinki-live](https://github.com/mgndxb/helsinki-live)).
- **Wikimedia EventStreams**: about 20 events/s ([wikipulse](https://github.com/Harshithatla/wikipulse)).
- **MTA subway GTFS-Realtime**: no longer needs an API key ([MTA](https://api.mta.info/#/)).
- **Exchange WebSockets** such as Coinbase's, which have per-IP rate limits ([Coinbase](https://docs.cdp.coinbase.com/exchange/websocket-feed/rate-limits)).

Avoid aisstream.io, which has disabled new sign-ups ([aisstream.io](https://aisstream.io/)) and reportedly shuts down on 31 December 2026 ([Open Waters](https://openwaters.io/ais/alternatives/aisstream/)). Also avoid OpenSky's REST API, which now accepts only OAuth2, has daily credit quotas and is non-commercial only ([OpenSky](https://openskynetwork.github.io/opensky-api/rest.html)). Even 800 messages/s, about 69M a day, fits on one node. So the argument for Spark in streaming is stateful windows with watermarks, joins between streams and static tables, and exactly-once writes to Delta. The honest way to add load is to replay a large historical dataset into Kafka at 10–100x speed.

## Ranked recommendation: model the grid first, map fire exposure second

The ranking weighs five criteria:

- How clearly the data needs Spark, measured rather than argued.
- Whether there are several related sources with explicit join keys.
- Open access and licence.
- Whether there is a live feed for incremental production loads.
- Whether a full run costs under about $50.

| Rank | Project | Spark-forcing core | Related sources and join keys | Access and licence | Live or incremental hook | Main risk |
|---|---|---|---|---|---|---|
| 1 | Grid-electrification demand lakehouse | ResStock individual 15-min profiles: 3.55 TB / 19.3B rows (baseline) plus 2–3 heat-pump upgrades | GHCNh hourly (nearest station to county centroid, hour); ResStock county weather (GISJOIN, hour); EIA-930 (balancing authority, hour); Census TIGER/ACS (GISJOIN to FIPS) | Anonymous S3 us-west-2, CC BY 4.0; NOAA and EIA free | GHCNh daily, EIA-930 hourly | Simulated data; no balancing-authority-to-county crosswalk found yet |
| 2 | Global wildfire exposure of buildings | Overture's 2.55B buildings × FIRMS's 0.55B detections (Sedona, skewed) | ERA5 or GHCNh wind and humidity (grid cell or station, hour); Overture roads and places (H3); ACS tracts | Anonymous S3 us-west-2 with per-source licences; FIRMS needs an Earthdata login | New FIRMS detections; monthly Overture diffs | Matching Sedona and Spark versions; mixed licences |
| 3 | NYC multimodal mobility | TLC 2009–2026 (~3.5–4.5B trips): ~3B point-in-polygon lookups, 4-schema unification, hourly zone panels | Citi Bike, MTA hourly ridership, MTA CBD trips, GHCNh (zone or station, hour); MTA GTFS-RT live | Free downloads, anonymous S3 | Monthly TLC drops plus GTFS-RT stream | The DuckDB baseline may match Spark |
| 4 | Health price transparency | TiC JSON (files up to 1 TB) and the rate × NPI explosion | NPPES, Part D, Open Payments, hospital price files (NPI, TIN, CPT/HCPCS, ZIP) | Public by federal rule; spread across insurer websites | Monthly insurer files (slowly changing dimension, SCD2) | Scattered access, storage, data quality |
| 5 | News-driven crypto and equity signals | Exploding GDELT GKG plus Binance tick data for all symbols | SEC CIK and Form 4, FINRA (fuzzy organisation-to-ticker matching, 15-min windows) | GDELT free; Binance terms; US access unverified | GDELT every 15 min, Binance daily, exchange WebSockets | Geo-blocking; fuzzy entity resolution |
| 6 | Wikipedia attention × knowledge graph | Flattening 1.5 TB of Wikidata; pageview-to-QID join; clickstream PageRank | mediawiki_history (page_id); Wikidata sitelinks (title to QID) | Free over HTTPS, no registration | Hourly and daily dumps | Pageview volume not measured |
| 7 | US vessel trajectories and port congestion | Splitting 2015–2025 MarineCadastre AIS (~1 TB, est.) into voyages | Port polygons, NOAA weather (H3 cell, MMSI, time) | CC0, Azure Blob | Daily files | File sizes unverified |

The electrification lakehouse ranks first because its need for Spark is measured rather than argued. 3.55 TB per scenario cannot land on a laptop SSD. The 550k-file layout forces partition tuning. Comparing an upgrade with the baseline is a real 19-billion-row self-join.

A design that would satisfy a sceptical reviewer has three layers. The bronze layer reads the OEDI Parquet in place in us-west-2 and parses GHCNh PSV for 2018 and 2012, matching the AMY2018 and AMY2012 releases listed in NREL's catalogue ([catalog.json](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/catalog.json)). The silver layer builds hourly building loads and tidy hourly weather. The gold layer produces:

- County-hour and balancing-authority-hour loads, weighted following NREL's guidance.
- Upgrade-minus-baseline deltas for two or three heat-pump packages.
- Load sensitivities to heating and cooling degree-hours, checked against EIA-930 observed demand.

The DuckDB baseline is easy to stage. Vermont's 8.16 GB runs anywhere; then try California or the full baseline and log where DuckDB stalls. For the incremental leg, apply the fitted county weather sensitivities to live GHCNh observations and compare that nowcast with live EIA-930 demand every hour. That gives Delta MERGE and data-quality checks real work to do. Your existing dbt skills can carry over to the gold layer.

One gap needs closing before you build: a crosswalk from balancing authorities to counties, which this research did not find. ComStock's commercial-building releases can extend coverage later.

Wildfire exposure ranks second because its need for Spark comes from the shape of the join, on fully open and live data. A distance join between 2.55 billion polygons and half a billion skewed points is exactly where single-node spatial engines report scaling problems. The usual approach is to generate candidates with H3 cells and then refine them with an exact `ST_DWithin`. The project also produces maps, turns Overture's monthly releases into a natural change-data-capture problem (a full outer join on `id`), and adds weather context from GHCNh or ERA5 at the nearest grid cell. The risks are tooling and licensing. Sedona and Spark versions must line up, and this research did not verify Sedona's compatibility with Spark 4.x. Overture's licences also vary by source. Overture's bounding-box columns give you a fallback: plain Spark SQL can still prune files if Sedona lags.

Choose NYC instead if instant recognition by a hiring manager matters most, and then make the Spark case explicitly:

- Assign zones to lat/lon-era trips with Sedona or H3.
- Unify the four schemas.
- Handle Manhattan and airport skew with AQE or salting.
- Join hourly zone panels to Citi Bike, MTA ridership, weather and congestion-pricing counts.
- Add a streaming leg on MTA's GTFS-RT feed, which needs no key.

Expect the DuckDB baseline to finish most individual steps. The write-up should say so, and argue for Spark on the combined pipeline, incremental Delta loads and the ability to scale out. Reviewers of the CoinCap project will be looking for exactly that honesty.

Price transparency should move to first place if you are targeting health-tech roles, since its need for Spark is the easiest to defend. GDELT plus Binance is the natural follow-on to CoinCap, but first check from your own network that you can reach data.binance.vision.

Do not use any of the following as the primary dataset:

- GH Archive, because of the 2025–2026 data collapse.
- Reddit, because of terms-of-service risk.
- OpenSky, because access is limited to approved research use.
- IEX, because it needs a native decoder and 17.5 TB of storage.
- Criteo, because its features are hashed and its licence is non-commercial.
- Citi Bike, BTS, GHCN-Daily, EIA-930, NPPES, SEC EDGAR or REES46 on their own. Each fits in DuckDB on a laptop.

## Conclusion

The standard of evidence has flipped. "Spark was needed" is now a claim you prove with a documented failure of a single-node engine on your own data, not a property of famous datasets. The leading single-node engine changes with each major release. Published comparisons moved from DuckDB 1.3 ([Polars](https://pola.rs/posts/benchmarks/)) to DuckDB 2.0 ([DEV Community](https://dev.to/aiexplore369zoho/duckdb-vs-spark-sql-in-2026-one-laptop-ran-tpc-h-17x-faster-than-spark-and-the-three-places-spark-1dip)) in about 18 months, so the failure has to be re-measured rather than quoted. The datasets that clear the bar have also moved. Transaction logs such as taxi trips, clicks and trades mostly no longer clear it. Simulation output, global geospatial layers and nested regulatory filings now do, because their difficulty comes from layout, joins and parsing as well as size.

The second lesson is that public data is unstable, and handling that instability is a production feature you can demonstrate. Over roughly the last two years:

- ISD stopped at 2025.
- GH Archive's volume collapsed about 100x.
- aisstream.io began shutting down.
- PatentsView moved to the USPTO.
- Overture's bucket kept only its three most recent releases.
- Binance changed its timestamp units without warning.

Earlier, IRS Form 990 data left AWS ([AWS Registry](https://registry.opendata.aws/irs990/)).

A pipeline that pins source versions, detects schema drift and alerts on volume anomalies is what separates a production-grade Spark project from a notebook that happens to run on a cluster.
