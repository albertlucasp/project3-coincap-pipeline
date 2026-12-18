# Free public government, finance, healthcare, civic and market datasets that genuinely need Apache Spark

Research date: 2026-12-18. Method note: this session's network blocked direct fetches of sec.gov, fec.gov, cms.gov / download.cms.gov, gdeltproject.org, databricks.com and data.binance.vision (HTTP 403 / DNS refusal from the session proxy). Facts about those portals therefore come from search-engine snippets of the official pages, GitHub-hosted documentation, and secondary sources, and are labelled as such. Byte sizes could not be measured with HEAD requests. Where a figure is old, its date is given.

Calibration used throughout ("does it beat a 16–32 GB laptop running DuckDB/Polars?"): DuckDB and Polars can run TPC-H at roughly 1 TB scale on one laptop, though the Ibis test used a 96 GiB MacBook (see the laptop-feasibility section). So "a few hundred GB of tabular CSV" alone does NOT force Spark. What forces Spark is (a) multi-TB raw volume, (b) huge single nested JSON/XML/binary files that need parallel, streaming parsing, (c) row explosion from flattening or cartesian expansion, (d) entity resolution / fuzzy joins with large candidate-pair counts, or (e) graph algorithms over 100M+ edges.

---

## GDELT 2.0 (Events, Mentions, Global Knowledge Graph)

### Takeaway
GDELT 2.0's GKG is the clearest "has to be Spark" public dataset in this group. It was 3.6 TB at only 353M records in an early snapshot and had 1.18B records by 2021, stored in nested, semicolon-and-comma-delimited fields that must be exploded. Events and Mentions are far smaller (tens to hundreds of GB) and are DuckDB-feasible. BigQuery hosts everything, but a single unfiltered GKG scan uses up the 1 TiB/month free query tier.

### Cited Findings
- Early GDELT 2.0 sizes: the GKG table "contains 353 million records totaling 3.6TB", EventMentions "501 million records totaling 104GB", and Events "159 million records totaling 63GB" (older blog post, roughly 2016; byte sizes are probably BigQuery logical/uncompressed sizes). — [GDELT blog: Just How Big Is GDELT?](https://blog.gdeltproject.org/creating-a-planetary-scale-open-dataset-just-how-big-is-gdelt/)
- An even earlier post put the GDELT 2.0 GKG at 1.47 TB "in its original compact nested delimited format", and said all GDELT 2.0 tables are in BigQuery. — [GDELT blog: GKG reaches 150 million records](https://blog.gdeltproject.org/gdelt-2-0-gkg-reaches-150-million-records/)
- GDELT says a single year of GKG (2015) needs "more than 2.5TB". — [GDELT data page](https://www.gdeltproject.org/data.html) (via search snippet)
- 2021 record counts: Events 2.0 = 563,735,007 records × 61 fields; EventMentions = 1,733,311,961 records × 16 fields; GKG = 1,181,195,967 records × 27 fields, for 8.14 trillion datapoints across GDELT. That post gives no byte totals. — [GDELT blog: Just How Big Is GDELT As Of 2021?](https://blog.gdeltproject.org/a-planetary-scale-open-dataset-just-how-big-is-gdelt-as-of-2021/)
- GKG 2.0 yields 3,674,479,943,064 datapoints in total. — [GDELT blog (2021 size post)](https://blog.gdeltproject.org/?p=13324)
- BigQuery: public tables live in project `gdelt-bq` (e.g. `gdelt-bq.gdeltv2.events`, `gdelt-bq.gdeltv2.gkg`), with date-partitioned versions that cut scan cost. — [GDELT researcher guide](https://karimiddouch.org/gdelt-guide.html); [GDELT: Announcing Partitioned BigQuery Tables](https://blog.gdeltproject.org/announcing-partitioned-gdelt-bigquery-tables/)
- BigQuery free tier: the first 1 TiB of query scanning per month is free, plus 10 GiB of storage. On-demand pricing after that is quoted at $6.25/TiB (older pages say $5/TB). The sandbox needs no credit card. One unfiltered scan of a 1.5 TiB table uses up the free allowance. — [ActivePieces BigQuery pricing 2026](https://www.activepieces.com/blog/google-bigquery-pricing-explained-2026-cost-guide); [AgentSQL BigQuery pricing](https://agentsql.com/bigquery-pricing); [GDELT researcher guide](https://karimiddouch.org/gdelt-guide.html)
- GKG nested fields: GDELT's own queries treat V2Themes as semicolon-delimited lists with a trailing character offset per entry, stripped with `REGEXP_REPLACE(V2Themes, r',\d+;', ';')` before SPLIT. V2Locations needs regexes to extract name, feature ID and lat/long. The GKG files are tab-delimited, which the codebook says "supports highly optimized fully parallelized streamed parsing". — [GDELT blog: GKG 2.0 sample BigQuery queries](https://blog.gdeltproject.org/google-bigquery-gkg-2-0-sample-queries/amp/); [GDELT blog: Nov 2021 GKG themes lookup](https://blog.gdeltproject.org/new-november-2021-gkg-2-0-themes-lookup/)
- Spark tooling: `spark-gdelt` (aamend) exposes `spark.read.gdeltGkg(...)` returning a typed `GKGEventV2` Dataset, but it was built for Scala 2.11 / Spark 2.1.0, so it is stale. The ScaDaMaLe course uses it, and Packt/O'Reilly's *Mastering Spark for Data Science* has GDELT chapters. — [lamastex/spark-gdelt](https://github.com/lamastex/spark-gdelt); [ScaDaMaLe GDELT notebook](https://lamastex.github.io/ScaDaMaLe/000_9-sds-3-x-trends/contents/000_9-sds-3-x-trends/030_Spark_GDELT_project_001.html); [O'Reilly: Mastering Spark for Data Science, GDELT chapter](https://www.oreilly.com/library/view/mastering-spark-for/9781785882142/ch03s02.html)

### Inferences
- **Estimate:** at the early ratio of about 10 KB per GKG record (3.6 TB / 353M), 1.18B records (2021) is roughly 12 TB logical, and more by late 2026. Events (about 400 B/record) and Mentions (about 200 B/record) extrapolate to roughly 220 GB and 360 GB by 2021. Even if this is off by 2x, GKG is multi-TB and Events+Mentions stay under about 1 TB.
- Why GKG is a Spark workload: each record carries many multi-valued nested fields (themes, persons, organizations, locations, tone, GCAM). Exploding just themes and organizations multiplies rows by 10–100x (estimate), so a working set of tens of billions of rows comes from about 1B source records. That is distributed-shuffle territory, especially for an "organization → ticker" fuzzy join or co-occurrence graph.
- Raw files are 15-minute zipped CSV drops (well known, but not verified this session because gdeltproject.org was blocked), which fits a Spark Structured Streaming or incremental batch design.
- Free-tier economics: querying GKG in BigQuery with column pruning and partition filters is cheap, but a full historical GKG feature build (all columns, all years) would cost real money ($6.25/TiB × multi-TB per pass). That pushes an honest portfolio design toward "bulk-download raw 15-minute files → Spark → Parquet/Delta". A local-mode laptop is feasible for one to a few months of GKG. Multi-year GKG needs a cluster (EMR / Dataproc / Databricks) or patience.
- Join keys: dates and 15-minute timestamps (to market bars), country codes / FIPS-like ActionGeo codes (to country dims), and organization names (fuzzy, to SEC company names / tickers, an entity-resolution problem).

### Gaps
- No current (2025–2026) byte size for GKG, Events or Mentions was found. The 2021 post gives only record and datapoint counts. Checking `gdelt-bq.gdeltv2.gkg` table metadata in BigQuery would settle it.
- Could not fetch the GDELT data page or masterfilelist (host blocked), so per-15-minute file sizes and current daily volume are unverified.

---

## SEC EDGAR (XBRL Financial Statement Data Sets, companyfacts, Form 4, 13F, full text)

### Takeaway
EDGAR's structured bulk products are small: companyfacts.zip is about 1.4 GB compressed (Nov 2026), Financial Statement Data Sets are 60–122 MB per quarter, and insider-transaction (Forms 3/4/5) data sets are 8–13 MB per quarter since 2006. All of these are DuckDB-sized. Only full-text filings at archive scale would plausibly need Spark, and no reliable total size for that was found. EDGAR is best used as a dimension/join hub (CIK) inside a bigger Spark project, not as the "big" dataset.

### Cited Findings
- companyfacts.zip "contains all the data from the XBRL Frame API and the XBRL Company Facts API" and is "updated and republished nightly at approximately 3:00 a.m. ET". — [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces?ref=edgartools.io) (via search snippet)
- companyfacts.zip size: about 1.39–1.4 GB compressed ("each over 1.4 GB in November 2026"), growing over time. One source claims about 7 GB but appears to conflate it with the DERA FSDS. Per-company JSON for Apple is about 3–4 MB compressed (15–20 MB uncompressed). — [compoundr GitHub issue #10](https://github.com/lorenzomagni/compoundr/issues/10); [Edgrapi bulk download guide](https://edgrapi.com/blog/how-to-download-sec-filings); [FundamentalsHub](https://fundamentalshub.com/blog/sec-data-json-format)
- Financial Statement Data Sets: quarterly ZIPs, recent quarters about 60–122 MB (2025 Q4 = 62.78 MB, 2025 Q3 = 121.92 MB). The page was last updated Dec 31, 2025. — [SEC Financial Statement Data Sets](https://www.sec.gov/data/financial-statement-data-sets) (via search snippet)
- Insider Transactions Data Sets: "extracted from the XML-based fillable portion of Forms 3, 4 and 5", covering January 2006 to the current period, published quarterly, with recent ZIPs about 7.6–13 MB. — [SEC Insider Transactions Data Sets](https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets); [SEC readme PDF](https://www.sec.gov/files/insider_transactions_readme.pdf)

### Inferences
- **Estimate:** companyfacts uncompressed is probably about 15–25 GB of deeply nested JSON (CIK → taxonomy → tag → units → array of facts with period, form and accession). Flattening it to a long fact table gives hundreds of millions of rows (estimate). DuckDB's JSON reader can handle this on a laptop, so it is a good Spark exercise in nested-document flattening (explode on maps of arrays) but not a necessity.
- Join keys: CIK is the backbone. CIK→ticker mapping (SEC `company_tickers.json`, known but not verified this session) links to price data. Form 4 gives issuer CIK, reporting-owner CIK and transaction dates for joins to daily or minute prices and to GDELT organization mentions.
- What would make EDGAR Spark-worthy: full-text parsing of all 10-K/10-Q/8-K documents (HTML/SGML) for NLP features, or joining every XBRL fact × daily price × news mention. EDGAR fair-access throttling (commonly cited as 10 requests/second with a declared User-Agent; not verified this session) makes bulk full-text crawling slow. Third-party corpora (e.g. EDGAR-CORPUS) are the practical route.

### Gaps
- No source for total EDGAR full-text archive size (TB) or the size of the Form 13F data sets. Search returned nothing reliable.
- The EDGAR rate-limit policy was not verified from sec.gov (host blocked).

---

## Free, big market data (Binance, Coinbase/Kraken, Stooq, FINRA, IEX)

### Takeaway
The two genuinely Spark-scale free market datasets are IEX HIST (DEEP/TOPS/DEEP+ pcap files, about 17.5 TB in total as of March 2026, binary and needing custom parsing) and the full Binance trades/aggTrades archive (all symbols since 2017; no published total, but certainly multi-TB uncompressed by estimate). Binance's API has been geo-blocked from US IPs (HTTP 451) since late 2022. Whether data.binance.vision bulk ZIPs are also blocked from the US is unverified. FINRA short volume and daily price files are small.

### Cited Findings
- Binance public data covers spot, USD-M and COIN-M futures: aggTrades, klines (1s–1mo) and trades, "all symbols", as daily or monthly ZIPs. Each ZIP has a `.CHECKSUM` (SHA-256) file. Monthly files appear on the first Monday of the month and daily files the next day. Repo license is MIT, but dataset use is governed by a separate `TERMS_AND_CONDITIONS.md`. — [binance/binance-public-data](https://github.com/binance/binance-public-data/)
- Binance schema: spot trades = trade Id, price, qty, quoteQty, time, isBuyerMaker, isBestMatch. Spot aggTrades add first/last tradeId. **Spot timestamps from 2025-01-01 onward are in microseconds** (futures examples remain 13-digit milliseconds). This is a schema-drift trap. Archived files may be replaced (logged fixes in 2022). — [binance/binance-public-data](https://github.com/binance/binance-public-data/)
- Coverage: spot back to 2017 (BTCUSDT from 2017-08-17) and USD-M futures from 2019 (BTCUSDT from 2019-09-08). — [dmikushin/binance-historical-data](https://github.com/dmikushin/binance-historical-data) / [Binance Vision API summary](https://zapi.ink/api/finance/binance-vision) (secondary)
- US restriction: Binance read-only public API endpoints became unavailable from the US and restricted locations around Nov 30, 2022, returning HTTP 451. A contributor closed the issue as "not related to this public data archive project". — [binance-public-data issue #200](https://github.com/binance/binance-public-data/issues/200)
- GCP IPs reportedly all resolve as US-based and are treated as restricted by the Binance API. — [Binance Developer Community thread](https://dev.binance.vision/t/binance-exceptions-binanceapiexception-apierror-code-0-service-unavailable-from-a-restricted-location-according-to-b-eligibility-in-https-www-binance-com-en-terms-please-contact-customer-service-if-you-believe-you-received-this-message-in-error/13729)
- USD-M `liquidationSnapshot` historical files were removed from data.binance.vision (reported May 2025). COIN-M snapshots were restored, and a linked thread says the data had not been updated since April 2024. — [binance-public-data issue #420](https://github.com/binance/binance-public-data/issues/420)
- IEX HIST (as of 2026-03-30): TOPS 2,414 files / 7,417.95 GB; DEEP 2,244 files / 7,393.19 GB; DEEP+ 326 files / 2,737.07 GB; **total 4,984 files / 17,548.21 GB**. Use is governed by the IEX Historical Data Terms of Use. — [vargalabs/iex-download](https://github.com/vargalabs/iex-download)
- IEX HIST is free with no registration, in pcap format (.pcap.gz). The 2017 launch notice said only the trailing 12 months would be kept, which has evidently changed. — [IEX: Introducing HIST](https://iextrading.com/trading/alerts/2017/014/); decoding libraries exist, e.g. [rosskidson/IEX_pcap (C++)](https://github.com/rosskidson/IEX_pcap)
- FINRA Daily Short Sale Volume files: free, posted by 6 pm ET on trade date, split by facility. Consolidated NMS files start Aug 1, 2018. They cover only off-exchange TRF/ADF media-reported trades, and data older than 365 days needs other files or the Query API. — [FINRA Daily Short Sale Volume Files](https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data/daily-short-sale-volume-files)
- One analysis describes the FINRA daily short-sale file history as 11.9 million rows, which is small. — [Vortex Capital Group](https://www.vortexcapitalgroup.com/insights/the-50-percent-short-volume-myth-what-the-daily-short-sale-file-actually-predicts)

### Inferences
- **Estimate:** IEX DEEP averages about 3.3 GB gzipped per file (7,393 GB / 2,244), roughly one file per trading day. Decompressing and parsing binary IEX-TP messages into order-book events is CPU-heavy and embarrassingly parallel by day, which suits Spark (mapPartitions with a native decoder) on a cluster. A laptop can do a few days to weeks. The full 17.5 TB archive cannot be done locally in reasonable time.
- **Estimate:** Binance trades for top pairs run hundreds of MB to a few GB zipped per symbol-month. With thousands of symbols over 8+ years plus futures, the full trades archive is plausibly tens of TB uncompressed. Order-of-magnitude only, since no source published a total. A single symbol (BTCUSDT) is laptop/DuckDB-scale. "All USDT pairs, tick-level, multi-year, with rolling-window features (VWAP, order-flow imbalance, realized vol per minute)" is Spark-scale.
- US-based developers: plan for the Binance REST API being blocked (451) and verify data.binance.vision access from your own network or cloud region before committing. Use a non-US cloud region, or Coinbase/Kraken as the US-legal alternative.
- Join keys: ticker symbol plus timestamp (to GDELT 15-minute windows, to SEC Form 4 by ticker/CIK and date, to FINRA short volume by symbol and date). Crypto has no CIK; link via asset names, which is fuzzy.

### Gaps
- No total-size figure for the Binance archive. Could not list data.binance.vision (host blocked).
- Not verified whether data.binance.vision static ZIPs are geo-blocked for US IPs (the issues found only concern the API).
- No sourced information gathered on Coinbase or Kraken historical bulk data, or Stooq daily equity prices (not researched in depth due to tool-call budget). Note: SEC MIDAS was not researched.

---

## Healthcare (CMS Part D, Physician & Other Practitioners, Open Payments, NPPES, hospital price transparency, Transparency in Coverage)

### Takeaway
Transparency in Coverage (TiC) payer machine-readable files are the standout "must use Spark" public dataset. Across payers they add up to about 1 PB of JSON per month, with single files up to 1 TB, deeply nested, and failing with non-streaming parsers. Databricks published a Spark-specific ingestion accelerator for them. By contrast, NPPES (about 11.5 GB CSV, about 9.7M rows), Part D prescribers (about 28M rows/yr), and Open Payments (about 16M records/yr) are laptop-sized but ideal NPI-keyed dimensions and facts to join against TiC.

### Cited Findings
- TiC industry volume: a Dec 23, 2025 Federal Register proposed rule says plans and issuers were posting "approximately a petabyte (PB) of information each month", partly due to "clinically implausible rates". — [Federal Register: Transparency in Coverage (2025-12-23)](https://www.federalregister.gov/documents/2025/12/23/2025-23693/transparency-in-coverage)
- UnitedHealthcare says its TiC files are JSON, "may contain millions of lines of data and be up to 1 terabyte (TB) in size". — [UHC Transparency in Coverage](https://transparency-in-coverage.uhc.com/)
- An earlier (2022-era) figure: UnitedHealth Group's data alone "requires over seven terabytes of storage and will be updated every 30 days". — [Healthcare Dive](https://www.healthcaredive.com/news/payers-transparency-coverage-final-rule-niall-brennan/629701/)
- UHC later cut usable rate data in its files, so volumes from different periods are not comparable. — [Serif Health: UHC walkback](https://www.serifhealth.com/blog/united-healthcares-massive-walkback-on-tic-data)
- Payer files are "often many 10's of gigabytes per file", "around 1 petabyte of data per month" across payers, reducible to "10's of gigabytes" of queryable Parquet per payer. Data-quality notes: rates with modifiers (25, 95) are too specific to benchmark, most payers ignore the service-code field, and network names are unstandardized. — [tynbil/transparency-in-coverage](https://github.com/tynbil/transparency-in-coverage)
- Databricks' TiC lakehouse accelerator reads the files directly in Spark, citing a 150 GB JSON file where local splitting into about 500 files "still leaves a lot to be desired". It uses a custom Spark Structured Streaming source that splits large JSON into partitions by offset. — [Databricks blog (2023-02-02)](https://www.databricks.com/blog/2023/02/02/creating-health-plan-price-transparency-coverage-lakehouse.html) (via search snippet; page fetch blocked)
- "Traditional JSON parsers run out of memory on files exceeding a few gigabytes; streaming parsers process records incrementally." — [SumHealth payer MRF analysis](https://sumhealth.org/blog/payer-mrf-analysis/)
- A vendor claims one month of their price-transparency data is larger than three years of all Medicare hospital, physician and drug claims (vendor claim, approximate). — [Clarify Health](https://clarifyhealth.com/blog/how-price-transparency-is-changing-healthcare)
- Hospital MRFs: JSON can exceed 1 GB (VUMC). The largest file in Trilliant's directory is Ascension Seton at 8.0 GB. A federal PRA analysis noted a "significant increase in the number of hospital pricing files that are one to seven gigabytes (GB) or larger", while many large hospitals produce compliant files under 200 MB. — [VUMC price transparency](https://www.vumc.org/pricetransparency/home); [Trilliant Hospital MRF Data Directory](https://oria-data.trillianthealth.com/); [AHA blog](https://www.aha.org/news/blog/2023-02-17-new-cms-report-shows-hospitals-and-health-systems-are-working-implement-price-transparency-policies-and); [ClearPrice](https://clearprice-health.com/articles/what-is-a-hospital-machine-readable-file/)
- NPPES: monthly ZIP about 1.1 GB, main CSV about 11.5–11.7 GB with **330 columns** (taxonomy repeated _1.._15), about 9.6–9.8M rows (9,798,758 in the Sept 2026 file), plus a weekly incremental ZIP of about 6 MB. CMS calls it "very large (exceeds 4 GB)". — [kaydvn/nppes-npi-cleaned-csv](https://github.com/kaydvn/nppes-npi-cleaned-csv); [open-data-duck issue #675](https://github.com/nikmarch/open-data-duck/issues/675); [NPPES registry help](https://npiregistry.cms.hhs.gov/help/help); [NBER NPPES](https://www.nber.org/research/data/national-plan-and-provider-enumeration-system-nppesnpi)
- Medicare Part D Prescribers by Provider and Drug: about 28M rows and 22 columns per year, latest data year 2024 (2013–2024 available, page modified May 21, 2026). About 331M rows cumulatively for 2013–2024 (aggregator figure). — [data.cms.gov Part D by Provider & Drug](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug); [Gigasheet sample](https://www.gigasheet.com/sample-data/medicare-part-d-prescribers-2024); [Dataplex catalog](https://docs.dataplex-consulting.com/data-catalog/cms-data-feeds-dataset/cms-data-feeds-catalog/medicare-part-d-prescribers-by-provider-and-drug)
- Medicare Physician & Other Practitioners by Provider and Service: covers 2013 through data year 2023. — [data.gov catalog](https://catalog.data.gov/dataset/medicare-physician-other-practitioners-by-provider-and-service-23337)
- Open Payments PY2024 (published June 30, 2025): $13.18B across **16.16M records** for 651,977 physicians, 338,340 NPPs and 1,288 teaching hospitals. All active program years total 88.25M records / $76.99B. data.gov warns the 2024 general payment CSV "is a very large file". — [CMS GovDelivery bulletin](https://content.govdelivery.com/accounts/USCMSMEDICAID/bulletins/3e7e25d); [data.gov 2024 General Payment Data](https://catalog.data.gov/dataset/2024-general-payment-data)

### Inferences
- TiC is Spark-mandatory for three compounding reasons: (1) single files from tens of GB up to 1 TB, gzipped, that do not fit memory and must be stream-parsed in parallel; (2) the schema has `provider_references` (provider groups as lists of NPIs per TIN) referenced by ID from `in_network[].negotiated_rates[]`, so materializing "rate × NPI" is a cartesian explosion (one rate row × thousands of NPIs) yielding billions of rows per payer (estimate); (3) cross-payer deduplication and normalization of plan/network names. A 16–32 GB laptop can process one mid-size payer's monthly file slowly in Spark local mode. Multi-payer monthly snapshots need a cluster.
- Free-tier cost reality: storing even one month of all payers (about 1 PB) is far beyond any free tier. A credible portfolio scope is 2–5 payers × 1–3 months × a code subset (e.g. 500 shoppable CPT/HCPCS codes). That is still hundreds of GB to low TB raw, which genuinely justifies Spark.
- Join keys: NPI (TiC provider groups ↔ NPPES ↔ Part D ↔ Physician & Other Practitioners ↔ Open Payments), TIN/EIN (TiC provider groups, which can also link to IRS 990 for nonprofit hospitals), billing code (CPT/HCPCS) and taxonomy codes, and state / ZIP / FIPS from NPPES addresses to Census dims.
- Data-quality work that showcases Spark: NPPES has 330 wide columns with repeated taxonomy slots (unpivot), name and address standardization, deactivated NPIs, and implausible TiC rates (outlier filtering by code and region distributions with window functions).

### Gaps
- Could not fetch the Databricks post or CMS pages directly, so no per-file distribution of TiC sizes by payer, no exact row count for Physician & Other Practitioners per year (commonly about 9–10M; unverified), and no byte size for Open Payments CSVs.
- No primary source on the distribution of hospital MRF sizes. The 8 GB / 10 GB figures are anecdotal or vendor-reported.

---

## Government spending and politics (USAspending, FEC, IRS Form 990, PatentsView, Census)

### Takeaway
USAspending is the biggest of this group: the full Postgres database is over 1.5 TB, and the Award Data Archive is about 91 GB compressed / about 830 GB uncompressed CSV with 297-column contract rows. That is borderline-Spark on volume alone and Spark-worthy once entity-resolved against FEC, SEC and patents. FEC individual contributions (about 2–4 GB zipped per cycle) and PatentsView (about 239 GB, 151M citation rows) are laptop-feasible as tables, but the fuzzy entity resolution and citation-graph work on them is what justifies Spark. IRS 990 XML moved off AWS (updates stopped around end-2021) to monthly IRS ZIPs.

### Cited Findings
- USAspending full database "is over 1.5 terabytes and will continue to increase in size". — [USAspending Analyst's Guide](https://www.usaspending.gov/data/analyst-guide-download.pdf)
- Database download is a PostgreSQL `pg_dump --format=directory` archive restored with `pg_restore`. Mirrors/archives list about 145–200 GB compressed (e.g. Data Rescue Project 145.0 GB, Jan 2025 snapshot; a UCSB git-lfs repo "~200GB"). — [Data Rescue Project](https://portal.datarescueproject.org/datasets/usaspending-database/); [UCSB mirror](https://git.lsit.ucsb.edu/publicdata/usaspending)
- AWS hosts a USAspending RDS snapshot, described as updated nightly (an older AWS page says weekly). — [AWS Public Sector Blog](https://aws.amazon.com/blogs/publicsector/announcing-usaspending-gov-on-an-amazon-rds-snapshot); [AWS Open Data docs](https://docs.opendata.aws/usaspending/readme.html)
- Award Data Archive mirror: 91.4 GB compressed, FY2007–FY2026, one file per agency. Contracts_Full has 297 columns (2,260 files, 54.8 GB) and Assistance_Full 112 columns (2,260 files, 35.8 GB). Another source says the publisher posts about 4,600 per-agency ZIP/CSV files totaling 830 GB uncompressed. One source reports 6,638,350 transaction rows for FY2025 contracts (attribution among these mirrors uncertain). — [abigailhaddad/usaspending-bulk-awards (HF)](https://huggingface.co/datasets/abigailhaddad/usaspending-bulk-awards/blob/b4cd89d01244a3e5d78dd3dabef6677f98656453/README.md); [uspublicmoney data sources](https://uspublicmoney.com/data-sources)
- FEC individual contributions: the 2024-cycle itemized file is 4.24 GB zipped per one project (others say about 2.3 GB zipped per cycle, or 2–8 GB by cycle), and an estimated 10–15 GB uncompressed. Files are pipe-delimited and headerless, and cover itemized contributions over $200. Conduits (ActBlue/WinRed) report earmarked contributions that recipients re-report as memo entries, so there is a double-counting risk. A connector says the full dataset is about 123M records (scope unclear). — [diepjustin/ne-fec](https://github.com/diepjustin/ne-fec); [akettmann issue #4](https://github.com/akettmann/missouri_gov_feed/issues/4); [KitWorkflows guide](https://kitworkflows.com/guides/donor-intelligence-prospect-research/donor-intelligence-prospect-research-fec-data-download); [Morvs.ai on FEC filings](https://morvs.ai/writing/fec-committee-filings/); [glama connector](https://glama.ai/mcp/connectors/io.github.arvindrk/us-gov-public-data/tools/fec_individual_contributions)
- IRS Form 990 e-file XML: the AWS Registry entry is marked Deprecated ("historic data will no longer be available via the Registry of Open Data on AWS"). The IRS stopped updating AWS around end of 2021 and now posts XML ZIPs by year/month with yearly index files at `apps.irs.gov/pub/epostcard/990/xml/`, using the same file-naming convention as the old bucket but requiring download-and-unzip. — [AWS Registry: IRS 990](https://registry.opendata.aws/irs990/); [ARNOVA data list thread](https://groups.google.com/g/arnovadatacig/c/XTUdo1xotuA); [990-xml-reader issue #32](https://www.github.com/jsfenfen/990-xml-reader/issues/32)
- PatentsView snapshot (2026-03-19, data through Sept 30, 2025): about 239 GB uncompressed. `g_us_patent_citation` about 151M rows, `g_us_application_citation` about 77M, `g_other_reference` about 64M, `g_foreign_citation` about 45M. It includes disambiguated assignee, inventor and location tables plus persistent-ID crosswalks. **PatentsView migrated to the USPTO Open Data Portal (data.uspto.gov) on March 20, 2026.** — [filipinascimento/PatentsView_Snapshots](https://github.com/filipinascimento/PatentsView_Snapshots)
- An Academic Torrents mirror lists the PatentsView tables at 249,222,268,317 bytes (about 249 GB). — [Academic Torrents](https://academictorrents.com/details/2c6eb904b11a8e188c59e5e5ffdd06562950d84b)

### Inferences
- USAspending: 830 GB of uncompressed wide CSV (297 columns) is at the edge of a 16–32 GB laptop with DuckDB (doable but slow, disk-hungry). Converting it to partitioned Parquet/Delta, then joining transactions × recipients × parent companies × FEC employers is a reasonable Spark job. Restoring the 1.5 TB Postgres dump locally is impractical. Prefer the Award Data Archive CSVs or the AWS RDS snapshot.
- FEC: one cycle is DuckDB-trivial. Spark is justified by donor entity resolution across all cycles (1980s→2026, roughly 100M+ itemized rows, estimate). Names, employers, occupations and addresses are free text, so you need blocking (ZIP3 + surname soundex) plus pairwise similarity (Jaro-Winkler) and connected components to cluster donors. Pairwise candidate generation is quadratic within blocks and is the classic Spark ER workload (e.g. Splink's Spark backend; known, not verified this session).
- IRS 990: XML with multiple schema versions across years. Flattening schedules (officer compensation, grants paid) with spark-xml / `from_xml` is a nested-document workload. EIN joins to TiC TINs (nonprofit hospitals), USAspending recipients, and FEC/lobbying via fuzzy org names.
- PatentsView: 239 GB fits DuckDB on disk. Spark (GraphFrames) is justified for citation-graph algorithms (PageRank / connected components on about 151M+ edges), and for fuzzy-matching assignee names to SEC company names / CIK.
- Census CBP/ACS: small dimension tables (county/ZIP-level, FIPS-keyed). Never a reason for Spark, but useful for normalizing spending, prescriptions or payments per capita.

### Gaps
- No official USAspending transaction-count total and no current official download size (usaspending.gov not fetched).
- No official FEC row counts or file sizes (fec.gov blocked). Figures above come from secondary sources and conflict (2.3 vs 4.24 GB zipped).
- No total size for IRS 990 XML (all years), and current IRS ZIP sizes not verified.
- Census CBP/ACS sizes not researched (assumed small, which is an inference).

---

## Other: CourtListener, Open Food Facts, World Bank/IMF

### Takeaway
CourtListener bulk data (free, S3, quarterly, opinions text is the largest file) is a plausible text-heavy Spark source, but no size was found. Open Food Facts is small (about 4.9M products, about 8 GB Parquet) and does not justify Spark. World Bank/IMF are small dims.

### Cited Findings
- CourtListener: bulk files are streamed to an AWS S3 bucket (accessible with `aws s3 sync --no-sign-request`), regenerated quarterly (last day of Mar/Jun/Sep/Dec), "free of known copyright restrictions", and the opinions file is the largest because it includes opinion text. Parquet versions exist only via third parties (e.g. Harvard LIL COLD Cases). — [CourtListener Bulk Legal Data](https://courtlistener.com/help/api/bulk-data/); [harvard-lil/cold-cases](https://huggingface.co/datasets/harvard-lil/cold-cases/blob/main/README.md)
- Open Food Facts: the HF Parquet product database is about 4.93M rows and 7.93 GB. The full daily JSONL dump (`openfoodfacts-products.jsonl.gz`) has no published size (an older June 2024 JSONL export was 7.68 GB). — [openfoodfacts/product-database (HF)](https://huggingface.co/datasets/openfoodfacts/product-database); [Open Food Facts data](https://world.openfoodfacts.org/data); [openfoodfacts-jsonl-export (HF)](https://huggingface.co/datasets/openfoodfacts/openfoodfacts-jsonl-export)

### Inferences
- CourtListener + RECAP (PACER dockets) could support a Spark NLP/text-join project (e.g. litigation against companies → CIK via fuzzy party names). Without a size figure, it should not be pitched as "needs Spark" until measured.
- Open Food Facts is a good nested-JSON flattening exercise but not big data. Polars/DuckDB handle it comfortably.

### Gaps
- No CourtListener total size or row counts found. Global Fishing Watch was not researched (out of budget; likely covered by a mobility researcher). World Bank/IMF not researched (small dims by assumption).

---

## Laptop feasibility (Spark local mode vs cluster) and free-tier cost

### Takeaway
On a 16–32 GB laptop, DuckDB/Polars beat Spark local mode on anything that is "just big tables", up to hundreds of GB to roughly 1 TB on disk. Spark earns its place only with multi-TB raw volume, parallel parsing of huge nested or binary files, row-exploding flattening, large-scale entity resolution, or graph algorithms. Being honest about this in the portfolio is itself a strong signal.

### Cited Findings
- Coiled's TPC-H comparison: for larger-than-memory local data, DuckDB (or Dask) is the recommendation and "Spark fails here pretty easily" (post about 2.5 years old). — [Coiled TPC-H](https://docs.coiled.io/blog/tpch.html)
- Ibis ran TPC-H at sf=1024 (about 1 TB) on a single MacBook Pro with 96 GiB RAM using DuckDB, DataFusion and Polars (streaming). — [Ibis: Querying 1TB on a laptop](https://ibis-project.org/posts/1tbc/)
- Polars' vendor-run PDS-H (May 2025): at SF-10, Polars streaming 3.89 s, DuckDB 5.87 s, PySpark 120.11 s. At SF-100, DuckDB 19.65 s vs Polars 23.94 s. — [Polars benchmarks](https://pola.rs/posts/benchmarks/)
- At SF1000, Polars' default runtime hits a 2^32−1 row limit per frame (failed 18 of 22 queries) until the 64-bit runtime is used. — [krishiv-engine PR #838](https://github.com/KrishivAI/krishiv-engine/pull/838)
- One write-up: DuckDB peaked at 3.7 GB RSS on TPC-H SF10 while the Spark JVM sat at 25.6 GB (single-author post, weak source). — [DEV Community](https://dev.to/aiexplore369zoho/duckdb-vs-spark-sql-in-2026-one-laptop-ran-tpc-h-17x-faster-than-spark-and-the-three-places-spark-still-wins)
- BigQuery: 1 TiB of free query scanning per month, then $6.25/TiB on demand. — [ActivePieces](https://www.activepieces.com/blog/google-bigquery-pricing-explained-2026-cost-guide)

### Inferences
Verdict table (sizes from findings above; "estimate" where extrapolated):

| Dataset | Approx. volume | Laptop DuckDB/Polars OK? | Spark genuinely needed? |
|---|---|---|---|
| TiC payer MRFs | ~1 PB/month industry; files up to 1 TB | No (beyond 1 payer subset) | **Yes**: streaming nested JSON, cartesian NPI explosion |
| IEX HIST DEEP/TOPS | 17.5 TB pcap.gz total | Only days to weeks | **Yes**: binary decode at scale, order-book rebuild |
| GDELT GKG (raw) | Multi-TB (estimate ~12 TB+ by 2021) | Only weeks to months | **Yes**: nested delimited explode, org→ticker ER |
| Binance trades, all symbols | Multi-TB to tens of TB (estimate) | Single symbol yes | **Yes** at all-symbol tick scale with windowed features |
| USAspending | 1.5 TB DB; ~830 GB CSV | Borderline (slow) | Yes when joined + ER'd across sources |
| PatentsView | ~239 GB | Yes | Only for graph algorithms / assignee ER |
| FEC indiv (all cycles) | ~2–4 GB zip per cycle | Yes per cycle | Only for multi-cycle donor ER |
| GDELT Events+Mentions | ~hundreds of GB (estimate) | Yes | No |
| NPPES / Part D / Open Payments | 11.5 GB / ~28M rows/yr / ~16M rows/yr | Yes | No (great join dims) |
| SEC companyfacts / FSDS / Form 4 | ~1.4 GB zip / ~100 MB/qtr / ~10 MB/qtr | Yes | No (CIK hub) |
| Open Food Facts | ~8 GB Parquet | Yes | No |
| FINRA short volume | ~12M rows | Yes | No |

- Spark local mode on a 16–32 GB laptop is fine for developing and unit-testing Spark jobs on samples (one payer file, one month of GKG, one week of IEX). The "cluster" story (EMR Serverless / Dataproc / Databricks) is what makes the full runs credible. Free tiers will not cover multi-TB processing, so budget for small paid cluster runs, or scope to a subset and document the scaling math.
- Storage, not compute, is often the binding constraint: 17.5 TB (IEX) or about 1 PB/month (TiC) cannot be mirrored. Design pipelines that stream from source to filtered Parquet (column and code subsets) rather than landing raw data.

### Gaps
- No direct benchmark of Spark local mode vs DuckDB on nested-JSON flattening or fuzzy-join workloads (where Spark's relative position is better than on TPC-H) was found.

---

## Concrete multi-source project ideas that genuinely need Spark

### Takeaway
The strongest honest "this has to be Spark" portfolio projects are (1) a healthcare price-transparency lakehouse (TiC payer JSON + NPPES + CMS Part D/Physician + Open Payments, joined on NPI/TIN), (2) news-driven market signals (raw GDELT GKG + tick/minute prices from IEX or Binance + SEC CIK/Form 4), and (3) "follow the money" entity resolution (FEC multi-cycle + USAspending + SEC + IRS 990 + PatentsView). In (3) the Spark justification is entity resolution and joins rather than raw size.

### Cited Findings
- TiC volume (about 1 PB/month; UHC files up to 1 TB) and Databricks' Spark streaming JSON approach. — [Federal Register](https://www.federalregister.gov/documents/2025/12/23/2025-23693/transparency-in-coverage); [UHC TiC](https://transparency-in-coverage.uhc.com/); [Databricks](https://www.databricks.com/blog/2023/02/02/creating-health-plan-price-transparency-coverage-lakehouse.html)
- NPI-keyed CMS datasets: NPPES about 9.8M rows × 330 columns; Part D about 28M rows/yr; Open Payments 16.16M records (PY2024). — [kaydvn/nppes-npi-cleaned-csv](https://github.com/kaydvn/nppes-npi-cleaned-csv); [data.cms.gov Part D](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug); [CMS bulletin](https://content.govdelivery.com/accounts/USCMSMEDICAID/bulletins/3e7e25d)
- GDELT GKG scale and nested fields; IEX HIST 17.5 TB; Binance tick archive with microsecond timestamps from 2025. — [GDELT 2021 size](https://blog.gdeltproject.org/a-planetary-scale-open-dataset-just-how-big-is-gdelt-as-of-2021/); [vargalabs/iex-download](https://github.com/vargalabs/iex-download); [binance-public-data](https://github.com/binance/binance-public-data/)
- USAspending 1.5 TB / 830 GB; FEC pipe-delimited free-text donor records; PatentsView disambiguated assignees and 151M citations; IRS 990 XML on IRS ZIPs. — [USAspending Analyst's Guide](https://www.usaspending.gov/data/analyst-guide-download.pdf); [uspublicmoney](https://uspublicmoney.com/data-sources); [diepjustin/ne-fec](https://github.com/diepjustin/ne-fec); [PatentsView_Snapshots](https://github.com/filipinascimento/PatentsView_Snapshots); [ARNOVA thread](https://groups.google.com/g/arnovadatacig/c/XTUdo1xotuA)

### Inferences
1. **Healthcare price transparency lakehouse (strongest "must be Spark").**
   - Sources: 2–5 payers' monthly TiC in-network + allowed-amount files (hundreds of GB to low TB gz per month for the subset, estimate), hospital MRFs for the same metro, NPPES, Part D, Physician & Other Practitioners, Open Payments, Census ACS by ZIP/county.
   - Join keys: NPI, TIN/EIN, CPT/HCPCS billing code, NUCC taxonomy, ZIP/FIPS.
   - Heavy operations: parallel streaming JSON parse; explode `negotiated_rates` × `provider_references` (the NPI cartesian blow-up); dedupe identical rates across plans; outlier detection of implausible rates using window percentiles by code × region; SCD2 on monthly snapshots; payer-vs-hospital-vs-Medicare price comparisons; correlation of industry payments (Open Payments) with prescribing (Part D).
   - Why not DuckDB: a single 100 GB–1 TB gzipped JSON document cannot be parallel-parsed or memory-held by one process, and the exploded rate × NPI table runs to billions of rows (estimate).
2. **News-driven market signals.**
   - Sources: raw GDELT GKG 15-minute files (months to years), GDELT Events/Mentions, minute or tick prices from Binance (all USDT pairs; check US access) or IEX DEEP/TOPS (US equities), SEC companyfacts and Form 4 (CIK), FINRA short volume.
   - Join keys: GKG organizations → company name → CIK → ticker (fuzzy entity resolution); 15-minute timestamp windows; dates.
   - Heavy operations: explode GKG themes/orgs/tone; ER with blocking and similarity; event-study windowed joins (returns from t−1h to t+24h around news spikes); rolling features per symbol per minute; Structured Streaming for the live 15-minute feed.
   - Why Spark: multi-TB GKG plus tick-level joins across thousands of symbols.
3. **"Follow the money" entity graph.**
   - Sources: FEC individual and committee files (all cycles), USAspending contracts/grants (830 GB CSV), SEC company names/CIK and Form 4 insiders, IRS 990 (EIN, officers, grants), PatentsView assignees, optionally lobbying disclosures (not researched).
   - Join keys: fuzzy organization and person names, EIN, CIK, addresses/ZIP, dates.
   - Heavy operations: blocking + Jaro-Winkler/TF-IDF similarity + connected components (GraphFrames) to build canonical entities, then graph analytics (donor ↔ employer ↔ contractor ↔ patent assignee).
   - Honest caveat: each table alone is laptop-sized except USAspending. Spark is justified by quadratic ER candidate pairs and graph algorithms, and the project write-up should say so.
4. **US equity microstructure from IEX pcaps (most "hardcore").**
   - Sources: IEX DEEP (7.4 TB) and TOPS (7.4 TB), joined to FINRA short volume and SEC Form 4 by symbol and date.
   - Heavy operations: decode binary pcap per day in `mapPartitions`, rebuild the limit order book, compute spread, depth and imbalance features.
   - Caveat: needs a native decoder (e.g. a C++ IEX_pcap library) and serious storage. Scope to 1–3 months for a portfolio project.
- Ranking for a portfolio whose explicit goal is "processing has to be done with Spark": (1) TiC healthcare, (2) GDELT GKG + markets, (3) IEX microstructure (hardest), (4) follow-the-money ER. Idea 1 also matches the NYC-taxi archetype best, since it is public, government-mandated, monthly and huge, and it adds a nested-JSON twist that NYC taxi lacks.

### Gaps
- No published end-to-end case study was found for the GDELT + market-price or follow-the-money combinations with measured Spark runtimes. Feasibility above is reasoned from component sizes.
- Lobbying disclosure data (Senate LDA) was not researched.
