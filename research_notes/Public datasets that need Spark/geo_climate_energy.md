# Public geospatial, weather/climate, environmental and energy datasets that need Spark

Method note: many doc sites could not be reached from this session (registry.opendata.aws, docs.overturemaps.org, ncei.noaa.gov, sedona.apache.org and planet.openstreetmap.org were blocked by the session network policy). The public S3 buckets themselves could be reached, so most sizes below were **measured directly on 2026-12-18** with anonymous S3 ListObjectsV2 calls and by reading Parquet footers through HTTP range requests (row counts come from the footer metadata, not from estimates). Those findings cite the S3 listing URL as the source and are marked "[measured 2026-12-18]". Figures marked "(estimate)" are extrapolations and the method is given for each. Everything else comes from web search results, with the URL given.

## 1. NOAA weather: GHCN-Daily, ISD / Global Hourly, and the GHCNh successor

### Takeaway
GHCN-Daily is small: 33 GB of Parquet, about 38M rows per recent year, 7 columns. It works as a dimension or enrichment table and does not need Spark by itself. The hourly station data is the Spark-scale part. The old ISD/Global Hourly feed is frozen after 2025, so it should not be the base of a new project. Its successor, GHCNh, is 8.3 TB on S3 (4.4 TB pipe-delimited period-of-record files plus per-year PSV and Parquet), roughly 190–230M rows per year, and 329 columns wide. Converting the raw PSV/CSV into tidy Parquet across about 17k stations and 50+ years is a real Spark ETL job. A single year of the published Parquet (6.5 GB) can be handled in DuckDB.

### Cited Findings
**GHCN-Daily (bucket `noaa-ghcn-pds`)**
- Layout: `csv/`, `csv.gz/` and `parquet/` prefixes, plus metadata files `ghcnd-stations.txt` (11.4 MB) and `ghcnd-inventory.txt` (36.4 MB) [measured 2026-12-18] — [S3 listing](https://noaa-ghcn-pds.s3.amazonaws.com/?list-type=2&delimiter=/)
- `csv.gz/by_year/`: 265 files, 14.6 GB. `csv.gz/by_station/`: 132,967 files, 12.2 GB. Legacy root-level `csv.gz/{year}.csv.gz` files stop at 2022 (stale). Total `csv.gz/` is 39.8 GB [measured 2026-12-18] — [S3 listing](https://noaa-ghcn-pds.s3.amazonaws.com/?list-type=2&prefix=csv.gz/)
- `parquet/`: 810,111 objects, 33.1 GB, Hive-partitioned as `by_station/STATION=…/ELEMENT=…/*.snappy.parquet` and `by_year/YEAR=…/ELEMENT=…/`. The by_station files are typically 4–6 KB each, a severe small-file layout [measured 2026-12-18] — [S3 listing](https://noaa-ghcn-pds.s3.amazonaws.com/?list-type=2&prefix=parquet/)
- `parquet/by_year/YEAR=2024/`: 137 files, **38,456,072 rows**, only 0.12 GB. Schema: `ID, DATE, DATA_VALUE, M_FLAG, Q_FLAG, S_FLAG, OBS_TIME` (long format, one row per station-day-element) [measured from Parquet footers 2026-12-18] — [S3 listing](https://noaa-ghcn-pds.s3.amazonaws.com/?list-type=2&prefix=parquet/by_year/YEAR=2024/)
- The data is live: `csv.gz/by_year/2026.csv.gz` (140 MB) was last modified 2026-12-15 [measured 2026-12-18] — [S3 listing](https://noaa-ghcn-pds.s3.amazonaws.com/?list-type=2&prefix=csv.gz/by_year/2026)
- Total row count (estimate): the 140 MB 2026 csv.gz holds a year of roughly 38M rows, about 270k rows per compressed MB. Applying that to the 14.6 GB by_year archive gives about 3–4 billion rows. Older years are probably less dense, so treat this as an upper-end estimate.

**ISD / Global Hourly (buckets `noaa-isd-pds`, `noaa-global-hourly-pds`), now frozen**
- `noaa-isd-pds/data/`: 713,032 gzip fixed-width files (one per station-year, `USAF-WBAN-YYYY.gz`), **125.2 GB compressed**, years 1901–2025. Recent years have about 13.3–13.6k station files and about 4.4 GB per year. 2025 is partial at 2.88 GB [measured 2026-12-18] — [S3 listing](https://noaa-isd-pds.s3.amazonaws.com/?list-type=2&prefix=data/)
- `noaa-isd-pds/isd-lite/`: 704,182 files, 24.7 GB (about 0.7 GB per year) [measured 2026-12-18] — [S3 listing](https://noaa-isd-pds.s3.amazonaws.com/?list-type=2&prefix=isd-lite/)
- `noaa-global-hourly-pds` (the same data as uncompressed CSV, one file per station-year): 711,412 files, **1,468.8 GB (1.47 TB)**, about 52 GB per year from 2015–2024 (2010: 43 GB; 2000: 19 GB; 1990: 12 GB). The last prefix is 2025 (34 GB), with objects last modified 2025-10-04 and no 2026 prefix [measured 2026-12-18] — [S3 listing](https://noaa-global-hourly-pds.s3.amazonaws.com/?list-type=2&prefix=2025/)
- NCEI describes GHCNh as the next-generation hourly dataset that replaces ISD. NOAA notices say direct ISD CSV download is ending and users should move to GHCNh. Sources disagree on the exact decommission date (one says 9/30/2023, others say a transition through May 2024, another gives an "end of life" of August 29 with no year shown), and a June 23, 2026 notice mentions a further "service location change" — [NCEI GHCNh product page](https://ncei.noaa.gov/products/global-historical-climatology-network-hourly); [NESDIS notice](https://www.nesdis.noaa.gov/news/global-historical-climate-network-hourly-integrated-surface-data-global-hourly); [NESDIS service location change](https://www.nesdis.noaa.gov/news/service-location-change-integrated-surface-data-global-hourly)

**GHCNh (bucket `noaa-ghcnh-pds`), the live successor**
- `hourly/`: 937,554 objects, **8,266 GB (8.3 TB)** in total. Breakdown: `access/by-station/` has 38,905 period-of-record PSV files (`GHCNh_{STATION}_por.psv`) totalling 4,419 GB. `access/by-year/` holds per-station-per-year PSV and Parquet totalling 3,008 GB. `archive/` holds v1.1.0 tarballs (c20260318) totalling 839 GB [measured 2026-12-18] — [S3 listing](https://noaa-ghcnh-pds.s3.amazonaws.com/?list-type=2&prefix=hourly/)
- 2024: 17,338 stations, with **Parquet at 6.5 GB and PSV at 114.3 GB** for the same content. Each recent year is about 110–131 GB in total. The 2026 Parquet files were last modified 2026-12-17, so the data is live [measured 2026-12-18] — [S3 listing](https://noaa-ghcnh-pds.s3.amazonaws.com/?list-type=2&prefix=hourly/access/by-year/2024/)
- Schema width: the NYC Central Park station (USW00094728) has 11,222 rows in 2024 and **329 columns**. Each variable (temperature, dew point, station and sea-level pressure, wind, …) comes with `_Measurement_Code`, `_Quality_Code`, `_Report_Type`, `_Source_Code` and `_Source_Station_ID` sidecar columns. Keys: `STATION, DATE, Year, Month, Day, Hour, Minute, LATITUDE, LONGITUDE, ELEVATION` [measured from Parquet footer 2026-12-18] — [S3 object](https://noaa-ghcnh-pds.s3.amazonaws.com/hourly/access/by-year/2024/parquet/GHCNh_USW00094728_2024.parquet)
- Rows per year (estimate): Parquet footers from a random sample of 120 stations, extrapolated to all 17,338 stations, give **about 189M (scaled by bytes) to 232M (scaled by station count) rows for 2024** [measured sample 2026-12-18; extrapolation is an estimate]

### Inferences
- Join keys: GHCN/GHCNh station ID with lat/lon (nearest-station or KNN join to any point dataset), plus a timestamp truncated to the hour or day. GHCNh rows are sub-hourly (the minute is present), so they need resampling to an hourly grid before joining with energy or air-quality data.
- Data-quality work that fits a portfolio: filtering on quality-code columns, duplicate reports from several report types (METAR/SYNOP) in the same hour, irregular timestamps, station relocations, and the ISD-to-GHCNh station-ID change (GHCNh uses GHCN-style IDs and ISD uses USAF-WBAN).
- Spark justification: parsing about 4.4 TB of PSV, or 1.47 TB of Global Hourly CSV, into a tidy long table (station, ts, variable, value, qc) with 329 columns melted is a genuine distributed ETL job. So is resampling about 17k stations × 50+ years, likely several billion rows in total (estimate from about 200M rows per year in recent years). A single year in the published Parquet (6.5 GB) is not a Spark job.
- The GHCN-Daily Parquet layout (810k files averaging about 41 KB) is a good case for compacting small files, but the data volume does not call for Spark.
- Do not build on `noaa-global-hourly-pds` or `noaa-isd-pds` for anything after 2025. Both stopped at 2025.

### Gaps
- Exact GHCNh total row count and per-year station counts before 2000 were not measured.
- Official NCEI retirement date for ISD could not be confirmed (ncei.noaa.gov was blocked and the search snippets conflict).
- The GHCNh license or terms were not checked directly. NOAA data is generally US-government public domain, but this was not verified this session.

## 2. ERA5 reanalysis (ARCO-ERA5 Zarr on Google Cloud, ERA5 on AWS)

### Takeaway
ERA5 is at petabyte scale (about 5 PB for the underlying archive). The ARCO Zarr store gives a 0.25° global grid of 721 × 1440 cells × about 1.32M hourly steps × 273 variables. Turning even a regional hourly slice into a table produces billions of rows; continental US at 0.25° hourly for 1940–2025 is about 18.7B rows per set of variables. The natural tool for Zarr is xarray/Dask rather than Spark. Spark makes sense after the Zarr-to-Parquet step, when the gridded table has to be joined to points (buildings, stations, sensors) by grid cell or H3 cell.

### Cited Findings
- The full ERA5 archive is about 5 PB. The ARCO copy is in bucket `gcp-public-data-arco-era5` (us-central1) — [google-research/arco-era5 GitHub](https://github.com/google-research/arco-era5); [DeepWiki summary](https://deepwiki.com/google-research/arco-era5)
- A tutorial opening the ARCO dataset (273 variables) reports a logical size of about 2 PB. Older repo documentation listed per-store sizes such as 2,252.61 TiB for model-level moisture, 89.26 TiB for a single-level forecast store and 3.55 TiB for single-level surface, but those are `-v2` stores and may be stale — [workshop tutorial](https://excited-co2.github.io/workshop_tutorial/main/ARCO-ERA5.html); [GitHub](https://github.com/google-research/arco-era5)
- Store `ar/full_37-1h-0p25deg-chunk-1.zarr-v3`: `time` has 1,323,648 hourly steps (units "hours since 1900-01-01"), `latitude` 721, `longitude` 1440, `level` 37, **273 data variables**. `2m_temperature` has shape [1323648, 721, 1440], dtype float32, **chunks [1, 721, 1440] (one global field per chunk)**, compressed with blosc/lz4 [measured from `.zmetadata` 2026-12-18] — [.zmetadata](https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3/.zmetadata)

### Inferences
- The 1,323,648-step time axis covers about 151 years from 1900. That is longer than ERA5's 1940-to-present period, so later (and possibly earlier) steps are presumably unpopulated placeholders. Verify before computing row counts.
- Calculation for a CONUS tabular slice (estimate): lat 24–50°N = 105 cells × lon 125–66°W = 237 cells = 24,885 grid cells. × 8,760 h = **about 218M rows per year**, and × 86 years (1940–2025) = **about 18.7B rows**. Global hourly for one variable is about 783B values (721 × 1440 × about 753,876 h), about 3.1 TB uncompressed float32 per variable.
- Because each chunk holds one global field for one hour, extracting a long point or regional time series means reading every time chunk (hundreds of thousands of GETs per variable). The ETL is I/O-bound and parallel, which suits Dask, Beam (which Google used to build ARCO) or Spark with a Zarr reader. A 16–32 GB laptop can only do small regional or short-period slices, and the run time is dominated by network transfer.
- Join keys: grid-cell (lat, lon) snapped to 0.25°, or an H3 cell, plus hour. ERA5 is often joined to the nearest grid cell of a building, station or sensor, a regular-grid equi-join that is cheap once the cell index is computed.
- Egress: the ARCO bucket is on GCP (us-central1), so reading from AWS compute crosses clouds.

### Gaps
- No current official total size for the ARCO-ERA5 bucket. A `gsutil du` over a PB-scale bucket was not attempted.
- ERA5 on AWS (e.g. `nsf-ncar-era5`) was not measured this session.
- GCS egress pricing for public datasets was not researched.
- The existence and layout of a time-series-chunked ARCO variant (better suited to point extraction) were not checked.

## 3. OpenStreetMap planet and Overture Maps (GeoParquet)

### Takeaway
Overture is the strongest Spark-native geospatial source. The 2026-12-16.0 release is **626 GB of zstd GeoParquet in 1,036 files**, including **2,545,042,161 building footprints (278 GB)**, 356M road segments, 475M addresses and 99M places. A new release ships each month and only about three releases are kept in the bucket. The OSM planet is 96.5 GB as PBF (December 2026). AWS also publishes a weekly ORC planet (about 124 GB) that Spark/Athena can read directly. A country-level slice of Overture fits DuckDB. Global spatial joins against 2.5B polygons are where Spark plus Apache Sedona is justified.

### Cited Findings
**Overture (bucket `overturemaps-us-west-2`)**
- Releases present in the bucket: `2026-10-21.0`, `2026-11-18.0`, `2026-12-16.0` [measured 2026-12-18] — [S3 listing](https://overturemaps-us-west-2.s3.amazonaws.com/?list-type=2&prefix=release/&delimiter=/)
- Release 2026-12-16.0 totals: 1,036 objects, **625.7 GB** [measured 2026-12-18]. Sizes and file counts per theme/type: buildings/building 512 files, 277.7 GB. building_part 0.65 GB. base/land_cover 128 files, 109.1 GB. transportation/segment 128 files, 73.1 GB. transportation/connector 25.1 GB. base/land 31.1 GB. base/water 29.1 GB. addresses/address 64 files, 27.7 GB. base/land_use 19.2 GB. base/infrastructure 14.2 GB. places/place 16 files, 13.0 GB. divisions/division_area 4.6 GB — [S3 listing](https://overturemaps-us-west-2.s3.amazonaws.com/?list-type=2&prefix=release/2026-12-16.0/)
- Row counts from Parquet footers: **buildings 2,545,042,161**. Addresses 475,287,173. Transportation segments 355,982,260. Places 99,022,406 [measured 2026-12-18] — same listing.
- The buildings schema has 45 leaf columns: `id`, `names.*`, `sources[]` (property, dataset, license, record_id, update_time, confidence), `level, height, min_height, num_floors, subtype, class, facade_*, roof_*`, `geometry` (WKB), `has_parts`, `version`, `bbox.{xmin,ymin,xmax,ymax}`. Row groups are about 128 per file, about 5M rows per file. The places schema has 53 columns, including `confidence`, `websites`, `brand.*`, `addresses[]`, `categories`, `operating_status` [measured 2026-12-18]
- Layout: `release/{version}/theme={t}/type={y}/part-*.zstd.parquet`, Hive-partitioned by theme and type [measured 2026-12-18]

**OpenStreetMap**
- AWS `osm-pds` bucket: `planet-latest.osm.pbf` **96.46 GB** and `history-latest.osm.pbf` 166.3 GB. Weekly `2026/planet-YYMMDD.orc` files of about 123.7–124.1 GB sit next to PBFs of about 91.3–91.5 GB (February 2026). The `2026/` prefix holds 734 objects and 29.0 TB including changesets [measured 2026-12-18] — [S3 listing](https://osm-pds.s3.amazonaws.com/?list-type=2&delimiter=/)
- The OSM wiki gives the planet PBF as about 87 GB on 1 July 2026 (bzip2 XML 163.1 GB, uncompressed XML 2,254.4 GB). It conflicts with the 96.5 GB S3 file in December 2026, most likely because of growth and GB/GiB differences — [OSM wiki: Planet](https://wiki.openstreetmap.org/wiki/Planet)
- An Apache Sedona blog post (24 July 2026) describes reading raw OSM PBF straight into Spatial SQL and gives the full planet PBF as about 80 GB — [Sedona blog](https://sedona.apache.org/1.9.1/blog/2026/07/24/openstreetmap-meet-sedona-raw-osmpbf-to-spatial-sql/)

### Inferences
- License: OSM is ODbL (share-alike on derived databases). The Overture `sources.license` column shows the license varies by source. The commonly reported split (ODbL for OSM-derived themes such as transportation, base and parts of buildings; CDLA-Permissive-2.0 for places) could not be verified this session, so check docs.overturemaps.org.
- Laptop feasibility: scanning the 278 GB of buildings with DuckDB is possible (streaming Parquet, bbox pushdown). The 278 GB has to be downloaded or streamed first, though, and joining 2.5B polygons against millions of points or polygons globally on 16–32 GB RAM is impractical. The bbox columns allow cheap file and row-group pruning, so per-country or per-metro work is DuckDB territory.
- The work that calls for Spark: global point-in-polygon or polygon overlay (e.g. FIRMS fire points, about 0.5B, against 2.5B buildings), H3 tessellation of all buildings or segments, building-to-nearest-road distance joins (2.5B × 356M with KNN), and diffs between monthly releases (2.5B-row full outer join on `id` to detect changes).
- Releases are dropped from the bucket after about three months, so a pipeline needs to snapshot or pin the version it uses.

### Gaps
- Per-theme Overture licenses and the official retention policy were not verified (docs site blocked).
- Row counts for the land_cover, land_use and water types were not measured.
- Daylight Map Distribution (OSM in Parquet) was not checked.
- The Azure mirror was not checked.

## 4. Building footprints (Microsoft, Google) and US Census TIGER/ACS as dimensions

### Takeaway
Google Open Buildings v3 (about 1.8B footprints) and Microsoft Global ML Building Footprints (about 1.2–1.4B) are each at the same billion-row scale as Overture buildings. Overture already merges many of these sources and is easier to use as GeoParquet. Census TIGER/ACS are small dimension tables (counties, tracts, block groups) and are not Spark-scale.

### Cited Findings
- Google Open Buildings v3: about 1.8 billion building detections over a 58M km² inference area (Africa, South and Southeast Asia, Latin America and the Caribbean), from 50 cm imagery — [Google Open Buildings](https://sites.research.google/open-buildings/); [Earth Engine catalog](https://developers.google.com/earth-engine/datasets/catalog/GOOGLE_Research_open-buildings_v3_polygons)
- Microsoft Global ML Building Footprints: reported as about 1.4B ([datahub](https://datahub.io/commons/microsoft-building-footprints)), 1.24B (VIDA) and over 1.2B ([atlas.co](https://atlas.co/data-sources/google-open-buildings/)). The counts differ by version — [Microsoft GitHub](https://github.com/microsoft/globalmlbuildingfootprints)
- VIDA's merged Google+Microsoft dataset on Source Cooperative has 2,579,035,323 footprints in 185 partitions. A GEE community catalog lists 2,534,595,270 for a similar merge — [Source Cooperative VIDA](https://source.coop/vida/google-microsoft-open-buildings); [GEE community catalog](https://gee-community-catalog.org/projects/global_buildings/index.md)
- ResStock ships a census-tract lookup (`spatial_tract_lookup_table.csv`) and uses GISJOIN county/PUMA IDs (e.g. `G0200130`), which makes TIGER/ACS joinable to it — [OEDI AGENT_GUIDE.md](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md)

### Inferences
- In a project these footprint sets fill the same role as Overture buildings. Use one of them, not all three, unless deduplication or conflation is the point of the project (matching 2.5B polygons against 1.8B polygons by IoU is a strong Spark/Sedona exercise in its own right).
- TIGER/ACS as dimensions: tract polygons (about 85k nationally, an inference not verified this session) are broadcastable in Spark and do not force Spark.

### Gaps
- File sizes for the Google and Microsoft footprint datasets were not found.
- TIGER/Line and ACS sizes, vintages and access were not researched this session (census.gov not queried).

## 5. Air quality: OpenAQ, EPA AQS/AirNow, PurpleAir

### Takeaway
The OpenAQ S3 archive is small in bytes (about 19 GB compressed, estimate) but hard to ingest: about 24 million tiny daily CSV.gz files (about 0.8 KB average) across 56,931 locations, roughly 4B rows (rough estimate). The difficulty is the number of files and the listing work, not the volume. That is a legitimate distributed-ingest and compaction scenario, but once compacted to Parquet the data fits DuckDB. EPA AQS is national multi-million-row yearly files, which is laptop-scale. PurpleAir sits behind a paid points API with restricted historical access and is not a good free source.

### Cited Findings
- OpenAQ bucket `openaq-data-archive` (us-east-1) can be listed anonymously. Layout: `records/csv.gz/locationid={id}/year={yyyy}/month={mm}/location-{id}-{yyyymmdd}.csv.gz` (one file per location per day). Athena partitions are provider, country, locationid, year, month — [OpenAQ AWS docs](https://docs.openaq.org/aws/about); [OpenAQ Athena docs](https://docs.openaq.org/docs/querying-with-aws-athena)
- **56,931 `locationid=` prefixes** [measured 2026-12-18] — [S3 listing](https://openaq-data-archive.s3.amazonaws.com/?list-type=2&prefix=records/csv.gz/&delimiter=/)
- A random sample of 300 locations held 126,759 objects and 100.8 MB. Extrapolated, that is **about 24.1M objects and about 19.1 GB** (estimate). Location 2178 alone has 3,471 daily files totalling 2.6 MB [measured sample 2026-12-18]
- A sample of 77 files gave 203,734 rows in 905 KB, about 225 rows per compressed KB, which suggests **roughly 4B rows in total** (very rough estimate, since the sample used the earliest files per location)
- CSV schema: `location_id, sensors_id, location, datetime (ISO with local UTC offset, e.g. 2016-03-11T08:00:00-07:00), lat, lon, parameter (pm25, pm10, …), units (µg/m³), value` [measured 2026-12-18] — [sample object](https://openaq-data-archive.s3.amazonaws.com/records/csv.gz/locationid=2178/year=2016/month=03/location-2178-20160311.csv.gz)
- EPA AirData pre-generated files: seven types (including hourly, 8-hour and daily), split by parameter, temporal level and year, each covering the whole nation. They are "multi-million row files", updated twice a year (May and November). A CIRA mirror lists zipped yearly hourly files of about 365 MB — [EPA AirData file formats](https://aqs.epa.gov/aqsweb/airdata/FileFormats.html); [CIRA mirror](https://views.cira.colostate.edu/fed/DataFiles)
- PurpleAir: points-based API, 1M free points on signup. The historical endpoints were restricted "due to extremely heavy use" and need approval (post undated). Each request costs up to 5 points plus a cost per field — [PurpleAir API](https://community.purpleair.com/t/about-the-purpleair-api/7145); [Historical endpoints restricted](https://community.purpleair.com/t/historical-api-endpoints-are-now-restricted/1557); [API pricing](https://community.purpleair.com/t/api-pricing/4523)

### Inferences
- OpenAQ data-quality issues for the notes: mixed local UTC offsets in `datetime`, unit heterogeneity, the same physical site appearing under several location IDs or sensors, negative and sentinel values, and very uneven coverage (skew: some locations have years of data, many have a few days).
- Join keys: lat/lon (nearest GHCNh station by KNN, or an H3 cell), hour (after converting to UTC), and country or provider partitions.
- Listing about 24M S3 objects takes about 24k ListObjects pages, and opening 24M files sequentially from one machine takes many hours. A parallel Spark ingest (or reading through S3 Inventory plus a distributed read) followed by compaction into hourly Parquet partitioned by date is the defensible Spark step. Analysis afterwards does not need Spark.
- EPA AQS hourly (multi-million rows per parameter-year) is laptop-scale. It is useful as a regulatory-grade US reference to validate OpenAQ.

### Gaps
- The official OpenAQ total measurement count, archive size and per-provider license terms were not found (registry.opendata.aws was blocked).
- AirNow API terms and AQS API registration requirements were not verified this session.

## 6. Energy: NREL ResStock/ComStock, EIA-930, ENTSO-E, smart meters, WIND Toolkit/NSRDB

### Takeaway
NREL/NLR ResStock individual-building 15-minute load profiles are the clearest case of a free dataset that is too big for one machine. The **baseline alone (upgrade 0) of the 2025 AMY2018 release is 549,971 Parquet files, 3.55 TB, and 19.27 billion rows × 192 columns**, and the release has 33 upgrades (about 117 TB and 636B rows if the sizes are similar; estimate). Pre-aggregated county/PUMA profiles exist, and a single state such as VT (8 GB) fits a laptop, so the project has to commit to the individual-building tier for Spark to be honest. EIA-930, ENTSO-E and London Smart Meters are small (laptop-scale) and serve as correlated dimensions or validation series. The WIND Toolkit (500 TB) and NSRDB are HDF5/HSDS, which do not suit Spark.

### Cited Findings
**ResStock / ComStock End-Use Load Profiles (bucket `oedi-data-lake`, us-west-2)**
- Public read, CC BY 4.0, DOI 10.25984/1876417. The publisher is now the "National Laboratory of the Rockies (NLR)", NREL's name since December 2025. The data covers US residential and commercial building energy by building type and end use at 15-minute intervals. The README warns that some directories hold more than 300,000 objects and recommends `catalog.json` instead of listing — [OEDI README](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/README.md)
- Releases live at `<publication_year>/<dataset>_<weather>_release_<n>/`, where the year is the publication year, not the weather year. Current releases (per catalog.json): `2024/resstock_tmy3_release_2`, `2025/resstock_amy2018_release_1`, `2025/resstock_amy2012_release_1`, `2025/comstock_amy2018_release_3`, `2025/comstock_amy2012_release_2` — [catalog.json](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/catalog.json)
- Key templates: individual timeseries `timeseries_individual_buildings/by_state/upgrade={u}/state={STATE}/{bldg_id}-{u}.parquet`, weather `weather/state={STATE}/{county_gisjoin}_2018.csv` (hourly, per county). Counties and PUMAs use GISJOIN IDs and there is a tract lookup in `geographic_information/`. Each row is a weighted sample, and the guidance is at least 1,000 dwelling models per conclusion. Upgrade IDs are not stable across releases. ComStock 2025 release 3 has up to 66 upgrades — [AGENT_GUIDE.md](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md)
- `2025/resstock_amy2018_release_1` manifest: `timeseries_individual_buildings` is partitioned by 33 upgrades (0–32) × 51 states. Critical warnings: electric-panel-capacity outputs are wrong for like-for-like HVAC replacements, aggregates for upgrades 29–32 are in an interim path, and upgrade IDs are rendered in mixed ways — [manifest.json](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/manifest.json)
- **Baseline (upgrade=0) individual timeseries: 549,971 objects, 3,551 GB** [measured 2026-12-18] — [S3 listing](https://oedi-data-lake.s3.amazonaws.com/?list-type=2&prefix=nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/timeseries_individual_buildings/by_state/upgrade=0/)
- One building file (VT, bldg 100996, 7.0 MB): **35,040 rows (15-minute × 365 days) × 192 columns** (`bldg_id, timestamp, in.sqft, out.electricity.<end_use>.energy_consumption..kwh`, …). VT upgrade 0 has 1,342 files and 8.16 GB [measured 2026-12-18]
- One 2024–25 ComStock/ResStock annual-only release holds 5.9 TB across 30,055 objects for 260 upgrade packages and contains no timeseries — [AGENT_GUIDE.md](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md)

**EIA-930 (US hourly balancing-authority data)**
- The Hourly Electric Grid Monitor offers six-month bulk CSVs covering all balancing authorities (demand, subregional demand, day-ahead forecast, net generation, interchange), plus CSV/JSON/XLSX, an API, and flat files back to the start of the collection. Demand is posted about 1 h after the hour and other elements lag 1–2 days. Summing hourly values gives lower totals than other EIA publications — [EIA-930 about](https://www.eia.gov/electricity/930-content/about.html)
- PUDL republishes the EIA-930 tables as Parquet on cloud storage and Kaggle — [PUDL EIA-930 docs](https://catalystcoop-pudl.readthedocs.io/en/nightly/data_sources/eia930.html)

**ENTSO-E Transparency Platform (Europe)**
- The REST API needs a security token, issued after registration and approval requested by email to transparency@entsoe.eu. There is one endpoint (`web-api.tp.entsoe.eu/api`). No SFTP or bulk-file option was found. Data on the free re-use list is CC BY 4.0 — [ENTSO-E help center](https://transparencyplatform.zendesk.com/hc/en-us/articles/12845911031188); [entsoe-api-node README](https://github.com/rabinage/entsoe-api-node/blob/main/README.md); [Voltstack guide](https://speakerdeck.com/voltstack/how-to-get-entso-e-data-through-the-api)

**Smart meters**
- London Datastore "SmartMeter Energy Consumption Data in London Households": 5,567 households, half-hourly, November 2011–February 2014 (UK Power Networks / Low Carbon London). Zenodo derivatives list 5,560 series. A refactored release is CC BY 4.0 — [London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d); [Zenodo](https://zenodo.org/records/3898331); [4TU Low Carbon London](https://doi.org/10.4121/FBBE775B-48D8-469F-A39B-B64488BFD6FD)

**WIND Toolkit / NSRDB**
- The full WIND Toolkit is 500 TB (2018 update). The original 2015 release was 2 TB for about 120k sites. HDF5 files are in `nrel-pds-wtk`, and the HSDS copy is in `nrel-pds-hsds` (us-west-2, a 50 TB slice served by HSDS). NSRDB is also on AWS. NREL's Wind Resource Database is described as more than a petabyte — [AWS Big Data blog](https://aws.amazon.com/blogs/big-data/power-from-wind-open-data-on-aws/); [NREL press release 2018](https://nrel.gov/news/press/2018/nrel-releases-major-update-to-wind-energy-dataset.html); [NREL hsds-examples](https://github.com/NREL/hsds-examples)

### Inferences
- ResStock baseline arithmetic: 549,971 × 35,040 = **19,270,983,840 rows**. With 33 upgrades, if each is about 3.55 TB, the release is about 117 TB and about 636B rows (estimate; some upgrades may cover fewer buildings).
- Why it forces Spark: 3.55 TB will not fit on a 16–32 GB laptop's disk, let alone its memory. Typical jobs are resampling 15-minute data to hourly or daily across 19B rows, summing end uses into totals, rolling individual buildings up to county or PUMA hour with the sample weights (a groupBy over 19B rows), comparing upgrades against the baseline (joining 19B × 19B on bldg_id+timestamp), and joining to hourly weather by county GISJOIN × hour. The file layout (550k files of about 6.5 MB each) is also a small-file problem. Each file gives about one 7 MB task, so the job needs `maxPartitionBytes` tuning or coalescing.
- The honest way out: `timeseries_aggregates/` (by county, PUMA or state) is far smaller and laptop-scale. A project that uses only aggregates does not need Spark.
- London Smart Meters: 5,567 households × about 39k half-hours (27 months) ≈ 167M rows at most (inference that matches the commonly quoted figure, which was not verified). That fits DuckDB, so it is not a Spark dataset.
- EIA-930 (about 70 BAs × 8,760 h/yr × about 10 years ≈ tens of millions of rows; estimate) and ENTSO-E are small. They are useful as ground truth: compare ResStock+ComStock modelled load, summed by BA, against EIA-930 observed demand.
- WIND Toolkit and NSRDB are HDF5/HSDS. Spark has no native HDF5 reader, so h5pyd/xarray is the realistic route. They are not good Spark showcases unless pre-converted.

### Gaps
- ComStock individual-timeseries sizes were not measured.
- The exact London Smart Meters row count (Kaggle) was not verified.
- Pecan Street access terms were not researched.
- Low Carbon London full-dataset size was not found.
- The NSRDB size on AWS was not found.

## 7. Earthquakes/hazards (USGS) and wildfire (NASA FIRMS) as event tables

### Takeaway
FIRMS active-fire points are about 0.55B detections in total across MODIS and VIIRS. That is a good large event table for point-in-polygon or H3 joins against Overture buildings or land cover, but alone it is borderline DuckDB-scale. USGS earthquakes were not researched (believed small).

### Cited Findings
- FIRMS archive download: data older than 7 days as SHP, CSV or JSON, with an Earthdata login or email code. Yearly summaries per country are available as CSV — [FIRMS Archive Download](https://firms.modaps.eosdis.nasa.gov/download/); [Earthdata forum](https://forum.earthdata.nasa.gov/viewtopic.php?p=14071)
- VIIRS 375 m active fire data is available from 20 January 2012 (older NASA page) — [Earthdata VIIRS 375 m](https://earthdata.nasa.gov/data/instruments/viirs/viirs-i-band-375-m-active-fire-data)
- A 2026 ESSD preprint reports 548.5 million MODIS+VIIRS detections across FIRMS yearly global country files — [ESSD preprint essd-2026-1011](https://essd.copernicus.org/preprints/essd-2026-1011/essd-2026-1011.pdf)

### Inferences
- FIRMS (about 0.55B points) × Overture buildings (2.55B polygons) is a properly heavy distributed spatial join, exposure analysis of buildings within N km of a fire. Fire points cluster in Africa, Siberia and Australia, so there is spatial skew that Sedona's spatial partitioning (KDB-tree/quad-tree) handles and naive H3 bucketing would not.
- FIRMS joined with ERA5 or GHCNh (wind, humidity at fire time) adds the weather link.

### Gaps
- USGS ComCat size and format, and the FIRMS per-year VIIRS counts and total archive bytes, were not researched or found.

## 8. Laptop feasibility (DuckDB/Polars vs Spark local vs cluster) and S3 read cost

### Takeaway
DuckDB's spatial join now handles NYC-taxi-scale point-in-polygon (58M points × 310 polygons) in about 30 s on a laptop. So "it has spatial joins" alone does not justify Spark. Spark is warranted when one of these holds:
- the input does not fit on local disk (ResStock individual at 3.55 TB+, GHCNh raw at 4.4–8.3 TB, Global Hourly CSV at 1.47 TB);
- both join sides are at billion scale (2.5B buildings × 0.5B fires or 356M roads);
- the source has tens of millions of tiny objects (OpenAQ about 24M, ResStock 550k per upgrade, GHCN Parquet 810k).

The open data buckets measured here can be read anonymously, so they are not requester-pays. The practical limit is bandwidth and time, not billing.

### Cited Findings
- DuckDB v1.3.0 added a dedicated `SPATIAL_JOIN` operator that builds an in-memory R-tree on the smaller side. Joining 58,033,724 NYC taxi rides with 310 neighborhood polygons took about 30 s on a 36 GB MacBook M3 Pro, against about 30 min (about 18B ST_Intersects calls) without it — [DuckDB: Spatial Joins in DuckDB](https://duckdb.org/2025/08/08/spatial-joins.html); [Simon Willison summary](https://simonwillison.net/2025/Aug/23/spatial-joins-in-duckdb)
- DuckDB hash aggregation spills larger-than-memory group sets to disk (since 0.9.0) — [DuckDB external aggregation](https://duckdb.org/2024/03/29/external-aggregation.html)
- SpatialBench (Sedona project, 2025-09-22, single node, SF1/SF10): DuckDB 1.4.0 and SedonaDB 0.1.0 are about equal on filters, DuckDB is clearly faster on spatial aggregation, and SedonaDB is more consistent on complex joins and KNN. GeoPandas falls behind at SF10. This is a vendor-adjacent benchmark — [SpatialBench single-node results](https://sedona.apache.org/spatialbench/single-node-benchmarks/); [SpatialBench intro blog](https://sedona.apache.org/1.8.0/blog/2025/12/11/introducing-spatialbench-performance-benchmarks-for-spatial-database-queries/)
- A SIGSPATIAL 2025 paper reports a full self-join of 1.4B OSM geometries in under 3 hours on a commodity PC (not DuckDB) — [SIGSPATIAL 2025 paper](https://ad-publications.cs.uni-freiburg.de/SIGSPATIAL_spatialjoin_BBK_2025.pdf)
- AWS internet egress (third-party price summaries, US East): first 100 GB/month free, then $0.09/GB for the next 10 TB, $0.085, $0.07, then $0.05/GB above 150 TB. Same-region S3 transfer is reported as not billed — [CloudZero S3 pricing](https://www.cloudzero.com/blog/s3-pricing); [egresscost.com](https://egresscost.com/aws/s3-egress-pricing)
- Anonymous (unsigned) listing and GET worked in this session for `noaa-ghcn-pds`, `noaa-isd-pds`, `noaa-global-hourly-pds`, `noaa-ghcnh-pds`, `overturemaps-us-west-2`, `oedi-data-lake`, `openaq-data-archive`, `osm-pds` and `gcp-public-data-arco-era5` [measured 2026-12-18]

### Inferences
- Requester Pays buckets reject anonymous requests. Since every bucket above answered unsigned requests, none is requester-pays, and transfer charges fall on the bucket owner (AWS Open Data sponsorship) rather than the reader. Running compute in the bucket's region (us-west-2 for Overture and OEDI, us-east-1 for OpenAQ, NOAA and OSM; this mapping is partly inferred) is still faster. Egress pricing matters for data copied into the user's own bucket and then served out.
- Bandwidth arithmetic (estimate): ResStock baseline at 3.55 TB takes about 7.9 h at 1 Gbps or about 79 h at 100 Mbps. Overture buildings at 278 GB take about 37 min at 1 Gbps. GHCNh by-station PSV at 4.4 TB takes about 10 h at 1 Gbps.
- A feasibility ladder for a 16–32 GB laptop:
  - DuckDB is fine for GHCN-Daily (33 GB), one year of GHCNh Parquet (6.5 GB), EIA-930, London Smart Meters, EPA AQS, Overture places (13 GB / 99M rows), and per-country Overture buildings.
  - Spark local mode makes sense for teaching and testing on a state or month slice of the same code: one ResStock state (VT 8 GB) or one year of GHCNh.
  - Only a cluster (EMR, Dataproc or Databricks, ideally in us-west-2 or us-east-1) is realistic for full ResStock individual-building data (3.55 TB per upgrade), multi-decade GHCNh raw parsing, global Overture spatial joins, and ERA5 regional tabularization.
- Spark local mode on a laptop is no faster than DuckDB on laptop-sized data. Its portfolio value is that the same code scales to a cluster, so a project should show both a local dev slice and a cluster run.

### Gaps
- No authoritative AWS pricing page was fetched (only third-party summaries).
- GCS egress for the ARCO-ERA5 bucket was not checked.
- No published DuckDB benchmark at billions of points or on global Overture buildings was found.

## 9. Concrete multi-source project ideas that need Spark

### Takeaway
The most defensible ideas pair at least one dataset too big for a laptop (ResStock individual buildings, GHCNh raw, Overture buildings globally) with correlated datasets through explicit join keys (county GISJOIN/FIPS, H3 cell, nearest station, hour). Ranked below by how honestly each needs Spark.

### Cited Findings
- ResStock provides county GISJOIN, PUMA, a tract lookup and county-level hourly weather CSVs, which make it joinable to Census and NOAA data — [AGENT_GUIDE.md](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md)
- EIA-930 provides hourly demand by balancing authority for validation — [EIA-930 about](https://www.eia.gov/electricity/930-content/about.html)
- Sizes for Overture, GHCNh, OpenAQ, FIRMS and ERA5 are in sections 1–7 above.

### Inferences
1. **"Weather-driven residential electricity demand" (strongest Spark case).** Inputs: ResStock 2025 AMY2018 individual-building 15-minute data (19.3B rows baseline, 3.55 TB; optionally 2–3 upgrades for heat-pump scenarios), GHCNh 2018 hourly (nearest station to county centroid, or ResStock's county weather CSVs), EIA-930 2018 hourly demand by BA (observed ground truth), and Census TIGER counties/tracts plus ACS income as dimensions. Heavy operations: resample 15-minute data to hourly over 19B rows, weighted roll-ups to county × hour and BA × hour, join to weather on (county, hour), compare upgrades against the baseline (a join on bldg_id+ts at 19B scale), and compute heating/cooling degree-hour elasticities. Small files (550k objects) and state skew (CA and TX versus VT) add tuning work. Join keys: `bldg_id`, `county GISJOIN ↔ FIPS`, `timestamp (hour)`, `BA ↔ county crosswalk`.
2. **"Air quality vs weather vs roads" (Spark for ingest and spatial).** Inputs: OpenAQ (about 24M files, about 4B rows estimate), GHCNh (KNN nearest station per sensor, then an hourly as-of join), Overture transportation segments (356M) for road length and road class density per H3 res-8 cell around each sensor, and Overture places for points of interest. Heavy operations: distributed small-file ingest and compaction, a KNN spatial join between sensors and stations, H3 polyfill of 356M segments, and a time-aligned join at hourly granularity. The weak point is that after compaction the analytical core is smaller.
3. **"Global wildfire exposure of buildings."** Inputs: Overture buildings (2.55B), FIRMS (about 0.55B points), and optionally ERA5 wind or temperature at the nearest grid cell. Heavy operations: a distance join (buildings within X km of a detection) or H3-based candidate generation followed by exact ST_DWithin. This handles spatial skew and needs Sedona.
4. **"Monthly Overture change detection."** Diff consecutive releases (2.5B × 2.5B full outer join on `id` plus a geometry-change test), H3 aggregation of new buildings, and a join to ACS tracts in the US. It is cheap to explain and needs Spark only because of the join size.
5. **"ERA5 × GHCNh bias analysis."** Tabularize ERA5 2 m temperature for CONUS hourly (about 218M rows per year, 18.7B rows for 1940–2025), join to GHCNh stations by nearest grid cell and hour, and compute bias by station and season. The Zarr extraction step is more natural in Dask, so the Spark part is the join and aggregation.

### Gaps
- No public precedent (blog or repo) of exactly these combinations was searched for.
- The BA-to-county crosswalk source was not identified.

## 10. Tooling notes: Apache Sedona, H3, GeoParquet in Spark

### Takeaway
Apache Sedona is the standard spatial layer for Spark. It reads GeoParquet with bbox-based pruning, optimizes range and distance joins automatically, has H3 functions since 1.5.0, and can read raw OSM PBF. The Sedona team itself presents H3 as an approximation and not a replacement for exact geometry joins.

### Cited Findings
- Sedona added H3 functions in 1.5.0, e.g. `ST_H3CellIDs(geom, level, fullCover)`. Cell IDs are integers (a UDF is needed for string IDs). H3 is described as faster but less accurate, and converting polygons to H3 cells can be computationally expensive — [Sedona blog: Should you use H3?](https://sedona.apache.org/1.7.2/blog/2025/09/05/should-you-use-h3-for-geospatial-analytics-a-deep-dive-with-apache-spark-and-sedona/); [Mo Sarwat, H3 in Sedona](https://medium.com/@msarwat/h3-spatial-grid-support-in-apache-sedona-4fcb924127e5)
- The Sedona optimizer automatically optimizes range-join and distance-join queries. For GeoParquet it uses bbox metadata to skip files that cannot match the spatial predicate. It also offers an approximate S2-based equi-join alternative — [Sedona SQL Optimizer docs](https://sedona.apache.org/1.7.0/api/sql/Optimizer); [Sedona spatial joins tutorial](https://sedona.apache.org/1.7.0/tutorial/concepts/spatial-joins/)
- Sedona can read raw OSM PBF (2026 blog) — [Sedona blog](https://sedona.apache.org/1.9.1/blog/2026/07/24/openstreetmap-meet-sedona-raw-osmpbf-to-spatial-sql/)
- SedonaDB is a separate single-node engine from the Sedona project (comparable to DuckDB). SpatialBench supports DuckDB, GeoPandas, SedonaDB, SedonaSpark and Spatial Polars — [SedonaDB](https://sedona.apache.org/sedonadb/latest/); [SpatialBench repo](https://apache.googlesource.com/sedona-spatialbench)
- Overture building files carry a `bbox` struct (xmin/ymin/xmax/ymax) and WKB `geometry`, with about 128 row groups per file, so bbox predicate pushdown works even without GeoParquet-aware readers [measured 2026-12-18]

### Inferences
- A sound pattern for points (billions) against polygons (millions to billions): candidate generation by H3 cell (equi-join, shuffle-friendly) followed by an exact `ST_Contains`/`ST_DWithin` refinement, or Sedona's native spatial partitioning when the data is heavily skewed.
- Because Overture also exposes bbox columns, plain Spark SQL (without Sedona) can still prune with `WHERE bbox.xmin BETWEEN …`, which keeps a fallback path if Sedona versions lag the Spark version.

### Gaps
- Native GEOMETRY type support in Spark 4.x, and Spark/Sedona version compatibility as of December 2026, were not verified.
- The Databricks H3 built-in functions and the `h3-pyspark` package were not researched this session.
- No benchmark comparing H3-based and geometry-based joins in Sedona was found.
