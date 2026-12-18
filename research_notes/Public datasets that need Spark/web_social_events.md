# Public web, open-source, social, knowledge and e-commerce event datasets that genuinely need Apache Spark

Method caveat (read first): this session's network blocked direct page fetches (gharchive.org, data.gharchive.org, noreasontopanic.com and other hosts returned "not allowed"; the GitHub API was also blocked for these repos). Every figure below comes from web-search result summaries of the cited pages, not from reading the pages in full. Search summaries can misquote, so verify any number you plan to publish against the primary page. Figures are as of 2026-12-18 unless dated otherwise. Estimates are labelled "(estimate)". "DuckDB-feasible" means it runs on a 16–32 GB laptop with DuckDB or Polars spilling to disk.

## 1. GH Archive: size, events/day, schema drift, BigQuery copy and cost, joins (repo metadata, deps.dev, PyPI downloads, Stack Overflow, Hacker News)

### Takeaway
GH Archive is the strongest "this needs Spark" candidate for a code/OSS-ecosystem project: hourly gzipped NDJSON since 2011, a few TB compressed in total, deeply nested payloads that differ by event type, real skew (bots, mega-repos) and duplicates. **Big warning:** the data from October 2025 onward is badly degraded. GitHub removed commit lists from PushEvent payloads on 2025-10-07, the collector lost about 100x volume from October 2025, and since 2026-10-27 hourly files hold only about 3k events. Use roughly 2015 to September 2025 as a historical backfill, and treat 2025–2026 as a data-quality case study, not as trustworthy live data.

### Cited Findings
**Volume and format**
- In 2023, one day of GitHub activity came to more than 18 GB of JSON (about 2.3 GB gzip-compressed), close to 200K events per hour. DuckDB demonstrated parsing it with `read_json` and automatic schema detection — [DuckDB blog: Shredding Deeply Nested JSON (2023-03-03)](https://duckdb.org/2023/03/03/json)
- A 2025 community pipeline processes about 4M events/day with DuckDB → Parquet → Airflow — [BaseerAhmedTahir/gharchive-pipeline](https://github.com/BaseerAhmedTahir/gharchive-pipeline)
- Normal hourly volume is 60k–170k events per hour. Hour files used to be about 90 MB, then fell to about 35 MB — [gharchive.org issue #326](https://github.com/igrigorik/gharchive.org/issues/326)
- Every file from 2020 to August 2025 totals about 3.5 TB (compressed). The author ingested "billions of GitHub events" using Modal (a serverless fan-out) together with DuckDB — [Querying Billions of GitHub Events Using Modal and DuckDB, Part 1](https://noreasontopanic.com/p/querying-billions-of-github-events)
- A community summary put the whole raw archive at about 5 TB of json.gz since 2011. I could not attribute this figure to a primary source, and a follow-up search did not confirm it — (unverified; see Gaps)
- Conversion ratio: about 104 GB of raw GH Archive NDJSON became about 23 GB of Zstd Parquet, partitioned `data/TABLE/YYYY/MM/DD.parquet` with one file per event type per day. That derived dataset is licensed ODC-By v1.0 — [open-index/open-github dataset card](https://huggingface.co/datasets/open-index/open-github/blob/main/README.md)
- GH Archive captures events with a delay of a few minutes, and events during GitHub outages may be missing — [open-index/open-github dataset card](https://huggingface.co/datasets/open-index/open-github/blob/main/README.md)

**2025–2026 data-quality collapse (critical)**
- GitHub's Events API update dated 2025-10-07 (announced in an August 2025 changelog) removed `payload.commits` from PushEvent. Live PushEvents now carry only `before`, `head`, `push_id`, `ref` and `repository_id`. PullRequestEvent.pull_request was cut down to base, head, id, number and url (no title). The API version header stayed at 2022-11-28, so this was a silent breaking change — [GitHub community discussion #177111](https://github.com/orgs/community/discussions/177111); [developer-roadmap issue #9494](https://github.com/nilbuild/developer-roadmap/issues/9494)
- Issue #326 is titled "Hourly archives dropped to ~3k events per hour since 2026-10-27 — data is becoming unusable". It reports volume down about 100x since 2025-10-09, and one hour file holding 881 events against about 166k two days earlier. It links an earlier 100x-drop issue (#312) and an October 2025 incident — [gharchive.org issue #326](https://github.com/igrigorik/gharchive.org/issues/326)
- A separate report describes "significant data loss in GHArchive and OSSInsight" — [GitHub community discussion #178788](https://github.com/orgs/community/discussions/178788)
- Downstream projects have opened automated "[dq:volume] GH Archive data volume anomaly" issues — [tlamDson/github-analytics-data-pipeline #108](https://github.com/tlamDson/github-analytics-data-pipeline/issues/108)
- Reports conflict on the symptoms. One dataset page says the feed has been "almost only PushEvent" since mid-2025. Other analyses find hours since 2026-11 with no PushEvent, CreateEvent or DeleteEvent at all. No official GH Archive statement was found — [search synthesis of issue #326 and downstream reports](https://github.com/igrigorik/gharchive.org/issues/326)

**Spark precedent and pitfalls**
- Portfolio precedents exist: "PySpark pipeline over GH Archive with measured skew, join, small-file and pruning experiments" — [varunpatel11/github-events-spark](https://github.com/varunpatel11/github-events-spark). "Daily GH Archive pipeline on Databricks: Auto Loader, streaming MERGE, dbt (SCD2, reconciliation tests) and Airflow" — [yuntingkuma/gh-lakehouse-platform](https://github.com/yuntingkuma/gh-lakehouse-platform)
- Gzipped JSON is not splittable, so each .gz file is read by one task. A Databricks user converting gz JSON to Delta saw large CPU spikes and about 10 MB output files even with Auto Optimize. One workaround was to read the files as text and infer the schema afterwards — [Databricks community thread](https://community.databricks.com/t5/data-engineering/help-converting-gz-json-to-delta-causes-massive-cpu-spikes-and/m-p/18173)
- Coiled has a tutorial converting about 75 GB of GH Archive-style JSON to Parquet with Dask, reading hourly `.json.gz` straight from data.gharchive.org — [Coiled: Convert Large JSON to Parquet with Dask](https://docs.coiled.io/blog/convert-large-json-to-parquet-with-dask.html)
- ClickHouse hosts a GH Archive-derived "Everything you always wanted to know about GitHub" analysis with billions of events — [ghe.clickhouse.tech](https://ghe.clickhouse.tech/)

**BigQuery copy and cost**
- BigQuery on-demand pricing is $6.25/TiB scanned, with the first 1 TiB per month free. LIMIT does not reduce bytes scanned on GH Archive tables. Selecting fewer columns and filtering do help — [GH Archive skill docs (third-party)](https://smithery.ai/skills/gadievron/github-archive)
- Size estimates for the BigQuery tables conflict: about 400 GB per year table vs "multiple TiBs" for year wildcards, and 50–100 GB per month table. One example scan of 2025 with a type filter is flagged as "1+ TiB". None of this is official — [same third-party docs](https://smithery.ai/skills/gadievron/github-archive)
- Datasets are `githubarchive.day`, `.month` and `.year`; the 2011–2015 year tables hold full-year activity — [GH Archive garden clipping](https://anilkeshwani.github.io/garden/Clippings/GH-Archive)

**Join partners**
- PyPI downloads (`bigquery-public-data.pypi.file_downloads`): estimated at 440 TB in 2024. An older analysis reported 760 billion rows and 3.15 TB of physical bytes. Filtering one day scanned 463.5 GB in a 2024 example; a one-day, pip-only query on a project scanned 58.21 GiB (about $0.29) — [Tyler Hillery: How PyPack Trends queries 440TB of PyPI data](https://tylerhillery.com/blog/cost-effective-bq/); [hugovk: A surprising thing about PyPI's BigQuery data](https://dev.to/hugovk/a-surprising-thing-about-pypis-bigquery-data-2g9o); [Tempered Works: Analysing PyPI downloads (2024)](https://tempered.works/posts/2024/01/19/analysing-pypi-downloads/)
- deps.dev BigQuery dataset `deps_dev_v1` has tables such as `PackageVersionsLatest`, `DependenciesLatest` and `AdvisoriesLatest`, joined on (System, Name, Version). Google pays for storage; queries bill to your project — [deps.dev BigQuery docs](https://docs.deps.dev/bigquery/); [Google Cloud blog: Open Source Insights data in BigQuery](https://cloud.google.com/blog/products/identity-security/announcing-open-source-insights-data-in-bigquery/)
- Hacker News on BigQuery (`bigquery-public-data.hacker_news.full`) had more than 33M rows covering 2006–2022 in a 2023 walkthrough — [Voltron Data: HN stories with BigQuery and Ibis (2023-02-01)](https://voltrondata.com/blog/making-big-data-feel-small-analysis-of-hacker-news-stories-with-bigquery-and-ibis)
- A community answer says the Stack Overflow BigQuery public dataset (`posts_questions`) was last updated on 2022-11-25, so it is stale — [community answer](https://coderapp.vercel.app/answer/77619480)

### Inferences
- At the 2023 rate of about 2.3 GB gz/day, one year is about 0.8 TB gzip and about 6–7 TB raw JSON (estimate, using the 18 GB ÷ 2.3 GB ≈ 7.8x ratio). Ten years at varying volume comes to a few TB gz, which fits the 3.5 TB figure for 2020–Aug 2025.
- **Why Spark is justified:** (a) CPU-bound parsing of multi-TB nested JSON, where `payload` has a different shape for each of about 15 event types (PushEvent, PullRequestEvent, IssuesEvent, WatchEvent and so on). That calls for per-type `from_json` schemas or variant columns. (b) About 8,760 hourly files per year, each non-splittable, plus the small-files problem on write. (c) Skew: bot accounts and a few giant repos dominate event counts, so salting or AQE skew-join handling is needed. (d) Dedup on event `id` across late or reprocessed hours. (e) Sessionizing contributor activity by actor with window functions over billions of rows. (f) Joins against the dependency graph (deps.dev) and download facts.
- **Honest counterpoint:** the Modal+DuckDB write-up and DuckDB pipelines show that people do process GH Archive without Spark, either with a hand-rolled fan-out across many DuckDB workers or one day at a time. One year or less of GH Archive is DuckDB-feasible. The Spark story holds for multi-year backfills with heavy JOIN/skew/dedup logic, or with incremental MERGE into Delta or Iceberg.
- PyPI downloads cannot be downloaded as files. A single day of full-table scanning (about 463 GB) uses roughly half the free 1 TiB per month, and a full scan of about 400 TiB would cost roughly $2,500 (estimate: 440 TB ≈ 400 TiB × $6.25). Realistically you pre-aggregate in BigQuery (project × day × version × country, partition-filtered), export the small aggregate, and join it in Spark. Be honest in the write-up that BigQuery does the heavy lifting for that source.
- Join keys: GH Archive `repo.name` (owner/name; repos get renamed, so also use `repo.id`) and `actor.login`/`actor.id`. To reach PyPI or deps.dev, map package → source repo through deps.dev project mappings or the PyPI project URLs. Hacker News links to GH Archive by regex-extracting `github.com/owner/repo` from story URLs.
- The post-Oct-2025 degradation can become a showcase feature: Spark data-quality checks (row-count anomaly detection per hour or event type, schema-drift detection on payload fields) that would have flagged the collapse automatically.

### Gaps
- No official GH Archive total size, per-year size, or license text could be fetched (gharchive.org was blocked). The "~5 TB since 2011" figure is unattributed.
- I found no authoritative BigQuery GH Archive table sizes. Run `bq query --dry_run` to get exact bytes.
- No official GH Archive statement on whether or when the 2025–2026 collection issues will be fixed.
- deps.dev table sizes and the exact table that maps packages to GitHub repos were not confirmed.

## 2. Wikimedia: pageviews (hourly), clickstream (monthly), mediawiki_history, Wikidata JSON, and joins across them

### Takeaway
No single Wikimedia dataset needs Spark on its own (one month of English clickstream is about 0.5 GB). Spark becomes justified when you combine them across many projects and years: multi-year hourly pageviews for every wiki, joined to the 1.5 TB uncompressed Wikidata JSON dump (title→QID via sitelinks) and to mediawiki_history edit events. That combination involves billions of rows, large joins, and nested-JSON flattening. All of it is free over HTTPS, with no registration.

### Cited Findings
- **Pageviews:** hourly gzipped text files, sorted by domain_code and page_title. Each line holds domain code, page title, view count and (historically) response size; the response-size field was later dropped as inaccurate — [pagecounts-all-sites README](https://dumps.wikimedia.org/other/pagecounts-all-sites/README.txt); [Wikitech: Pageviews](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews)
- The path pattern is `/pageviews/$year/$year-$month/pageviews-$year$month$day-HH0000.gz`. The timestamp in the filename marks the end of the hour, in UTC. Hourly per-article data has no API equivalent, so the dumps are the only route to it — [Wikimedia analytics mailing list](https://lists.wikimedia.org/hyperkitty/list/analytics@lists.wikimedia.org/thread/STT7ET37VQTA5RYHZZNSSU2CU5ZD6TR4/)
- Pagecounts-ez is deprecated in favour of "Pageview Complete": bz2 daily files with the hourly counts embedded in each row — [Pageview complete readme](https://dumps.wikimedia.org/other/pageview_complete/readme.html); [Pagecounts-ez (deprecated)](https://dumps.wikimedia.org/other/pagecounts-ez/)
- Internally, hourly pageviews live in Parquet partitioned by year/month/day/hour — [Wikitech: Pageview hourly](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageview_hourly)
- A Phabricator task discusses replacing an hourly-released dump with a daily release that keeps hourly granularity, so the cadence may change — [Phabricator T403793](https://phabricator.wikimedia.org/T403793)
- **Clickstream:** monthly gzip TSV with no header; columns prev, curr, type (link/external/other) and n. Pairs with 10 or fewer requests are removed. `prev` is either an article title or one of other-empty, other-search, other-external, other-internal or other-other — [Clickstream readme](https://dumps.wikimedia.org/other/clickstream/readme.html)
- February 2015 had 22M pairs from 3.2B requests; February 2016 had 27M pairs from 6.7B requests — [wiki-research-l announcement](https://lists.wikimedia.org/hyperkitty/list/wiki-research-l@lists.wikimedia.org/thread/RNNGG5LZOO7MM3XKDDUTESXRM46OAAAU/); [Feb 2016 release notes](https://meta.wikimedia.org/wiki/Research:Wikipedia_clickstream/February_2016_Release_Notes)
- English clickstream for 2026-09 is reported at 33,553,254 rows (unofficial pipeline) — [open-data-duck issue #519](https://github.com/nikmarch/open-data-duck/issues/519). A Hugging Face mirror lists English monthly files at about 480–545 MB compressed for 2025–2026 — [Emulated-Inc/wikipedia-clickstream-enwiki](https://huggingface.co/datasets/Emulated-Inc/wikipedia-clickstream-enwiki/blob/main/README.md)
- **mediawiki_history:** revision, user and page events for all Wikimedia wikis since 2001, as TSV.bz2 (TSV was chosen over JSON to keep files small). Paths follow `/<YYYY-MM>/<wiki>/<YYYY-MM>.<wiki>.<range>.tsv.bz2`, with monthly ranges for big wikis, yearly for medium ones and all-time for the rest. Updated monthly, around the end of each month's first week — [mediawiki_history readme (mirror)](https://ftp.acc.umu.se/mirror/wikimedia.org/other/mediawiki_history/readme.html)
- Context: the full pages-meta-history XML dumps (all 202 files) took 14,371,294,447,992 bytes (about 14.4 TB; date not given) — [Meta: Dumps sizes and growth](https://meta.wikimedia.org/wiki/Data_dumps/Dumps_sizes_and_growth)
- **Wikidata JSON:** `latest-all.json.gz` was about 154 GB (gzip) / about 102 GB (bz2) in 2026-06, and decompresses to roughly 1.5 TB — [togatoga/wikidata-grep README](https://github.com/togatoga/wikidata-grep). Earlier figures: about 147 GB gzip (2025-07-09) — [Wikidata talk: Database download](https://www.wikidata.org/wiki/Wikidata_talk:Database_download); 141.2 GB — [KG-Registry](https://kghub.org/kg-registry/resource/wikidata/wikidata.html)
- A Rust streaming filter handles the full dump of about 110M entities in roughly 3 hours on one machine (undated) — [WXYC/wikidata-cache](https://github.com/WXYC/wikidata-cache)

### Inferences
- Join path: pageviews `(domain_code, page_title)` → normalize project (`en`, `en.m` → enwiki) → Wikidata `sitelinks.enwiki.title` → QID → Wikidata claims (instance-of, country, official website P856, GitHub repo P1324) → join to other domains. Clickstream `prev`/`curr` titles use the same title space. mediawiki_history adds page_id, revision and user events.
- **What forces Spark:** flattening 1.5 TB of nested Wikidata JSON (claims → qualifiers → references) into relational tables. Multi-year hourly pageviews for all projects adds billions of rows per month (estimate; no official size found), and joining them to about 110M QIDs is a large shuffle. PageRank or community detection over clickstream graphs needs GraphFrames. The skew is real: the Main Page and a few viral titles dominate pageviews.
- **Splittability gotcha:** read the bz2 Wikidata dump (splittable in Hadoop/Spark), not the gzip one. A single 154 GB .gz file goes to one Spark task (general Hadoop codec behaviour, consistent with the Databricks gz thread in section 1).
- **Honest counterpoint:** single-pass extraction from Wikidata runs fine on one machine (the Rust filter's ~3 h). One month of clickstream, or a few days of pageviews, is DuckDB-feasible. The Spark case rests on combining datasets and on history depth.

### Gaps
- No verified per-hour or per-year size for pageview dumps. Check the dumps.wikimedia.org/other/pageviews listings.
- No verified total size for mediawiki_history (all wikis), and no official recent clickstream row counts.
- No official current Wikidata entity count; about 110M is from an undated third-party README.

## 3. Common Crawl: WARC/WAT/WET, URL (columnar) index, host-level web graph, realistic sub-slices, us-east-1 vs egress

### Takeaway
Common Crawl is the plainest case of "must be Spark/cluster": each monthly crawl is about 2.0–2.3B pages and about 345–398 TiB uncompressed. The learnable sub-slices are the Parquet URL index (about 0.2 TiB per crawl, queryable even by DuckDB), the host/domain web graphs (hundreds of millions of nodes, billions of edges: a proper graph-processing job), and a sample of WET text files. Data is free over HTTPS or from S3 in us-east-1.

### Cited Findings
- 2026 monthly crawls: Oct 2026 (CC-MAIN-2026-43) 2.16B pages / 371.19 TiB uncompressed; Sep 2.17B / 361.4 TiB; Aug 2.14B / 360 TiB; Jul 2.14B / 364.01 TiB; Jun 2.10B / 354.59 TiB; May 2.16B / 365.56 TiB; Mar 1.97B / 344.64 TiB; Feb 2.1B / 363 TiB; Jan 2.3B / 398 TiB — [CC Oct 2026](https://commoncrawl.org/blog/october-2026-crawl-archive-now-available); [Sep 2026](https://commoncrawl.org/blog/september-2026-crawl-archive-now-available); [Aug 2026](https://commoncrawl.org/blog/august-2026-crawl-archive-now-available); [Jul 2026](https://commoncrawl.org/blog/july-2026-crawl-archive-now-available); [Jun 2026](https://commoncrawl.org/blog/june-2026-crawl-archive-now-available); [May 2026](https://commoncrawl.org/blog/may-2026-crawl-archive-now-available); [Mar 2026](https://commoncrawl.org/blog/march-2026-crawl-archive-now-available); [Feb 2026](https://commoncrawl.org/blog/february-2026-crawl-archive-now-available); [Jan 2026](https://commoncrawl.org/blog/january-2026-crawl-archive-now-available)
- From July 2026, URL-index Parquet files use ZStandard compression — [CC Jul 2026](https://commoncrawl.org/blog/july-2026-crawl-archive-now-available)
- The Columnar Index was renamed the "URL Index" on 2026-06-03; the data, schema and S3 location (`s3://commoncrawl/cc-index/table/cc-main/warc/`) are unchanged. It works with Athena, Spark, Pandas, Polars, Arrow and DuckDB — [CC blog: The Columnar Index Is Now the URL Index](https://commoncrawl.org/blog/the-columnar-index-is-now-the-url-index); [CC URL Index](https://commoncrawl.org/url-index)
- The URL index for CC-MAIN-2026-30 is listed at 0.22 TiB (third-party) — [ScrapeGrounds](https://scrapegrounds.com/resources/common-crawl-index). This conflicts with a CLI README's "~300 GB uncompressed metadata" per monthly partition — [common-crawl-cli](https://github.com/estebanpdl/common-crawl-cli)
- cc-index-table uses Spark to convert the sharded gzipped CDXJ index into Parquet/ORC and includes a CCIndexExport tool for exporting slices — [commoncrawl/cc-index-table](https://github.com/commoncrawl/cc-index-table)
- Common Crawl's official PySpark framework is cc-pyspark — [commoncrawl/cc-pyspark](https://github.com/commoncrawl/cc-pyspark). AWS shows EMR Serverless preprocessing Common Crawl for LLM fine-tuning — [AWS Big Data blog](https://aws.amazon.com/blogs/big-data/preprocess-and-fine-tune-llms-quickly-and-cost-effectively-using-amazon-emr-serverless-and-amazon-sagemaker/)
- DuckDB can query the URL index directly — [Querying the entire internet with DuckDB and Common Crawl](https://www.dumky.net/posts/querying-the-entire-internet-with-duckdb-and-common-crawl/)
- **Web graphs:** the May–Jul 2026 release (announced 2026-07-28) has 240.4M host nodes / 3.7B host edges and 118.0M domain nodes / 2.8B domain edges. 63.2% of domain nodes (74.5M) are dangling, and the largest SCC is 30.0M nodes. The Feb–Apr 2026 release has 269.0M host nodes / 9.4B edges and 124.6M domain nodes / 4.8B edges. Jun–Aug 2025: 691.1M host nodes / 5.0B edges. Hosts are stored in reverse-domain notation; domains are aggregated with the public suffix list — [CC host/domain graphs May–Jul 2026](https://www.commoncrawl.org/blog/host--and-domain-level-web-graphs-may-june-and-july-2026); [Feb–Apr 2026](https://commoncrawl.org/blog/host--and-domain-level-web-graphs-february-march-and-april-2026); [Jun–Aug 2025](https://commoncrawl.org/blog/host--and-domain-level-web-graphs-june-july-and-august-2025)
- **Access:** the bucket is in S3 us-east-1 and free to access. The S3 API needs an AWS account; HTTPS via data.commoncrawl.org needs none. Gzipped path listings (warc.paths.gz, wat.paths.gz, wet.paths.gz) give every file — [CC Get Started](https://commoncrawl.org/get-started). The bucket is shared and busy, so add retries or sync your slice into your own bucket — [AWS blog](https://aws.amazon.com/blogs/big-data/preprocess-and-fine-tune-llms-quickly-and-cost-effectively-using-amazon-emr-serverless-and-amazon-sagemaker/)

### Inferences
- A full crawl (about 370 TiB) is cluster-only. A learner can still do the following:
  - (a) The URL index for one crawl (about 0.2 TiB Parquet): DuckDB can handle it, so it does not prove the need for Spark by itself.
  - (b) The host graph, with 3.7–9.4B edges: PageRank or connected components in GraphFrames/GraphX is a real Spark workload. A billions-of-edges iterative algorithm is much harder in DuckDB (estimate).
  - (c) A WET sample (for example 1% of a crawl's files) for language ID, boilerplate removal, MinHash near-duplicate detection or domain classification with Spark NLP UDFs.
- **Cost:** run compute in us-east-1 (EC2/EMR) to avoid data transfer charges. Downloading over HTTPS to a laptop is free from Common Crawl's side but limited by your bandwidth. AWS cross-region and internet egress charges apply only when you copy out of AWS through your own account (standard AWS pricing; not verified in this research).
- Join keys: the reversed host or registered domain links the web graph, the URL index (`url_host_name`, `url_host_registered_domain`), Wikidata P856 "official website", and GitHub repo URLs found in page text.

### Gaps
- No verified count or size of WARC/WAT/WET files per crawl. The wet.paths.gz and wat.paths.gz listings would give this.
- I found no documentation of the current HTTPS rate limits (503 "slow down") on data.commoncrawl.org.
- No official per-crawl URL-index size, and the two third-party figures conflict.

## 4. Stack Exchange dump, Hacker News, Reddit (Pushshift / Academic Torrents): access status, size, legal/ToS caveats

### Takeaway
Reddit is the only one of the three that is truly Spark-scale: about 3.1 TB of zstd NDJSON for 2005–2024, and about 56 GB compressed per month in late 2025. Its legal footing is the weakest, though: it is redistributed Pushshift data after Reddit's 2023 licence changes. Stack Exchange dumps now sit behind a login with terms that ban LLM training, and redistribution is discouraged. Hacker News is small (tens of millions of rows) and is best used as a join/enrichment source, not as the Spark-scale driver.

### Cited Findings
**Stack Exchange**
- In July 2024 Stack Exchange stopped publishing dumps to the Internet Archive. Downloads now come from the user's settings page after login — [Archive Team wiki](https://wiki.archiveteam.org/index.php/Stack_Exchange); [Michael Tsai blog (2024-07-15)](https://mjtsai.com/blog/2024/07/15/stack-overflow-changes-data-dump-process/); [heise](https://www.heise.de/en/news/Stack-Exchange-restricts-data-access-for-generative-AI-and-the-rest-of-the-world-9823083.html)
- Downloaders must agree to personal or non-LLM-training use. Critics argue this conflicts with CC BY-SA — [Michael Tsai blog](https://mjtsai.com/blog/2024/07/15/stack-overflow-changes-data-dump-process/)
- The archive.org upload job was disabled on 28 March (2025 implied), and Stack Overflow asked people not to re-upload the dumps — [Feep! blog (2025-02-20 post, updated)](https://search.feep.dev/blog/post/2025-02-20-state-of-stackexchange)
- There was a brief watermarking experiment in early 2025. Unofficial archive.org uploads and Academic Torrents copies exist — [mendhak: taking a backup of Stack Overflow](https://code.mendhak.com/taking-a-backup-of-stackoverflow/)
- The BigQuery Stack Overflow dataset appears frozen at 2022-11-25 — [community answer](https://coderapp.vercel.app/answer/77619480)

**Hacker News**
- `bigquery-public-data.hacker_news.full` had more than 33M rows covering 2006–2022 (2023 article) — [Voltron Data](https://voltrondata.com/blog/making-big-data-feel-small-analysis-of-hacker-news-stories-with-bigquery-and-ibis)

**Reddit**
- Pushshift no longer hosts Reddit data for public download because of Reddit's licence changes; the data moved to Academic Torrents — [Academic Torrents (Wikipedia)](https://en.m.wikipedia.org/wiki/Academic_Torrents); [HN thread](https://news.ycombinator.com/item?id=36038684)
- The 2005-06 to 2024-12 bundle is 3,124,743,990,853 bytes (about 3.12 TB) of zstd NDJSON; for example, RC_2024-12.zst is 35.40 GB — [Academic Torrents: Reddit 2005-06 to 2024-12](https://academictorrents.com/details/ba051999301b109eab37d16f027b3f49ade2de13)
- Wikipedia describes the collection as June 2005 – June 2025, over 3.4 TB, in 476 zstd NDJSON files (RS_2025-06.zst is 18.68 GB) — [Academic Torrents (Wikipedia)](https://en.m.wikipedia.org/wiki/Academic_Torrents)
- Monthly torrents continue: for 2025-12, RC is 38.18 GB and RS is 18.24 GB. Maintainers are RaiderBDev and Watchful1, with links to the Arctic Shift project — [Academic Torrents: Reddit 2025-12](https://academictorrents.com/details/481bf2eac43172ae724fd6c75dbcb8e27de77734)
- Per-subreddit splits exist for 2005-06 to 2024-12 — [Academic Torrents: Subreddit comments/submissions](https://academictorrents.com/details/1614740ac8c94505e4ecb9d88be8bed7b6afddd4)

### Inferences
- Reddit full history is cluster-scale. zstd on NDJSON typically compresses about 5–10x, which puts 3.1 TB zst at roughly 15–30+ TB raw JSON (estimate, not verified). A single month of comments (38 GB zst) likely exceeds 200 GB of raw JSON (estimate), which already exceeds laptop RAM. Spark workloads here: JSON parsing, comment-tree reconstruction (parent_id → link_id joins), author sessionization, bot filtering, deleted/removed-content handling, and text NLP.
- **Splittability gotcha:** Hadoop does not split `.zst` monthly files by default, so each 38 GB file becomes one task. Stream-decompress and repartition to Parquet first.
- **Legal:** using Reddit dumps in a public portfolio carries ToS risk (redistributed data that Reddit has not licensed). Keep it local and publish only aggregates and code, or pick a different social source. Stack Exchange is CC BY-SA but now carries click-through terms; fine for a non-LLM portfolio, but don't redistribute the raw dump.
- Hacker News: DuckDB-feasible. Use it as an enrichment table (HN story URL → github.com repo → GH Archive).

### Gaps
- No verified 2025–2026 Stack Exchange dump size (posts XML, compressed or uncompressed) and no confirmation of the current release cadence.
- No current Hacker News row count or byte size; the Firebase API was not researched.
- No authoritative uncompressed size for the Reddit archive.

## 5. OpenAlex and Semantic Scholar: snapshot sizes, formats, citation-graph processing

### Takeaway
OpenAlex is an excellent, legally clean, Spark-worthy source: about 750–800 GB compressed (JSON Lines or Parquet) on a public S3 bucket with no AWS account needed, and works carry arrays of referenced works that explode into a citation graph of billions of edges. The Semantic Scholar Academic Graph adds about 2.4–2.5B citation records but needs a free API key and has its own terms.

### Cited Findings
- The OpenAlex 2026-10-14 release is about 755.5 GB compressed (works 675 GB, authors 74 GB, awards 5 GB). Loaded into PostgreSQL it takes about 3.3 TB — [science-as-data/openalex issue #1 (checked 2026-12-10)](https://github.com/science-as-data/openalex/issues/1); [From snapshot to science: OpenAlex to PostgreSQL](https://science-as-data.github.io/openalex/index.html)
- September 2026 release: about 626M records per format; about 745 GB compressed JSON Lines and about 770 GB Parquet. This third-party guide says the free snapshot is released quarterly — [Glasp: OpenAlex access, licence and quotas (Nov 2026)](https://glasp.co/posts/data-sources-openalex)
- March 2026 reference release: about 712 GB compressed — [openalexPro: Working with OpenAlex Snapshots](https://rkrug.github.io/openalexPro/articles/snapshot.html)
- Bucket `s3://openalex` (data/ prefix) needs no AWS account. The official tutorial uses `aws s3 sync --no-sign-request` and recommends checking the current size with `aws s3 ls --summarize` — [OpenAlex: Download the Snapshot](https://help.openalex.org/tutorials/download-the-snapshot/); [OpenAlex Snapshot](https://help.openalex.org/access/snapshot/)
- OpenAlex also documents full-text PDF access — [OpenAlex docs: Full-text PDFs](https://docs.openalex.org/download-all-data/full-text-pdfs)
- Semantic Scholar reports 214M papers, 2.49B citations and 79M authors. The introductory API-key rate limit is 1 RPS — [Semantic Scholar API overview](https://semanticscholar.org/product/api)
- The S2 datasets citations file is 2.4B records in 30 files of about 8.5 GB; one README excerpt gives papers as about 100M records in 30 files of about 1.8 GB (counts vary by release). Bulk download requires an API key obtained through a form, free of charge, subject to terms — [Semantic Scholar datasets latest release](https://api.semanticscholar.org/datasets/v1/release/latest); [The Semantic Scholar Open Data Platform (arXiv 2301.10140)](https://arxiv.org/pdf/2301.10140)

### Inferences
- OpenAlex works at about 675 GB compressed is likely several TB uncompressed (estimate). Exploding `referenced_works` yields billions of (citing, cited) edges (estimate, in line with S2's 2.4B). Spark workloads: explode plus self-join for citation counts by year and field, PageRank or HITS in GraphFrames, co-authorship graph construction, author/institution rollups by ROR, and dedup or merge across releases (incremental MERGE).
- Join keys: DOI (across OpenAlex, S2, Crossref and Wikidata P356), ORCID (authors), ROR (institutions), OpenAlex/S2 corpus IDs, and arXiv IDs. You can link to GitHub by regex-extracting github.com URLs from abstracts or S2 full-text fields (estimate of feasibility).
- **Honest counterpoint:** a single-table aggregate over the OpenAlex Parquet (about 770 GB) is borderline for DuckDB on a laptop with a large SSD. The graph algorithms and multi-billion-edge joins are what tip it to Spark.

### Gaps
- No official current OpenAlex snapshot size table (the help page was truncated in search results). The quarterly cadence is a third-party claim.
- No verified uncompressed size for OpenAlex works or for the S2 citations dataset.
- The licence terms of the S2 datasets (vs OpenAlex CC0) were not confirmed in detail.

## 6. E-commerce / behavioral: REES46, Amazon Reviews 2023, Criteo 1TB, Taobao, MovieLens 32M — which truly need Spark

### Takeaway
Most popular e-commerce clickstream datasets look big but are DuckDB-feasible: REES46 is about 285M events (single-digit GB compressed), Taobao about 100M rows, MovieLens 32M is a 239 MB zip. Only Criteo 1TB (4.37B rows, more than 1 TB raw) truly exceeds a laptop, but its features are anonymized and hashed, which makes for a weak data-engineering business story. Amazon Reviews 2023 (571M reviews, about 61B tokens of text plus metadata) is the best e-commerce Spark case when the workload is NLP or text-heavy.

### Cited Findings
- **REES46:** about 285M events across 7 months (Oct 2019–Apr 2020). October 2019 alone is about 42.4M events from 3M users and about 5.3 GB of CSV; Oct+Nov is about 14.7 GB of CSV. The Kaggle download is about 4.6 GB compressed. Cart-event tracking is inconsistent and "tracking changes six times in two months" — [Kaggle: eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store); [saianirudhB/ecommerce-product-analytics](https://github.com/saianirudhB/ecommerce-product-analytics)
- Community projects process 110M REES46 events with DuckDB or ClickHouse on one machine — [akapraveen/ecommerce-clickstream-analytics](https://github.com/akapraveen/ecommerce-clickstream-analytics); [Runduk322/rees46-ecommerce-analytics](https://github.com/Runduk322/rees46-ecommerce-analytics)
- **Amazon Reviews 2023:** 571.54M reviews, 54.51M users, 48.19M items, 30.14B review tokens and 30.78B metadata tokens, 33 categories, May 1996 – Sep 2023. JSONL(.gz) per category; keys are `user_id` and `parent_asin` (variants share a parent) — [amazon-reviews-2023.github.io](https://amazon-reviews-2023.github.io); [HF McAuley-Lab/Amazon-Reviews-2023 README](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/blob/main/README.md?code=true)
- **Criteo 1TB:** 24 daily files, more than 4 billion lines and more than 1 TB uncompressed (4,373,472,329 instances); the compressed archive is 342 GB. It is now hosted via WeTransfer. A corrupt day_18.gz affected downloads between 2023-04-22 and 2023-05-10 — [Criteo AI Lab download page](https://ailab.criteo.com/download-criteo-1tb-click-logs-dataset/); [LIBSVM Criteo TB doc](https://www.csie.ntu.edu.tw/~cjlin/libsvmtools/datasets/docs/criteo_tb/criteo_tb_document.pdf); [Criteo 2015 press release](https://www.criteo.com/news/press-releases/2015/07/criteo-releases-industrys-largest-ever-dataset/)
- Criteo's licence is listed as CC BY-NC-SA 4.0 on Hugging Face — [HF criteo/CriteoClickLogs](https://huggingface.co/datasets/criteo/CriteoClickLogs/tree/main). One arXiv table says "7 days", which contradicts Criteo's own 24 days — [CriteoPrivateAd arXiv](https://arxiv.org/html/2502.12103v2)
- **MovieLens 32M:** a 239 MB zip with 32,000,204 ratings, 2,000,072 tags, 87,585 movies and 200,948 users, from 1995-01-09 to 2023-10-12 — [GroupLens ml-32m](https://grouplens.org/datasets/movielens/32m/); [ml-32m README](https://files.grouplens.org/datasets/movielens/ml-32m-README.html)

### Inferences
- **Verdicts:** REES46, Taobao and MovieLens are not Spark-necessary; DuckDB or Polars is faster, and Spark would be over-engineering. That is the same trap as the CoinCap project. Criteo needs Spark on size, using frequency encoding of high-cardinality categoricals across 4.4B rows, which is a huge shuffle. It is a better fit for an ML-feature-pipeline story than for an analytics story. Amazon Reviews 2023: about 61B tokens is roughly 200+ GB of raw text and JSON (estimate at about 4 chars/token). Spark is justified for tokenization, embeddings or UDF sentiment, MinHash near-duplicate or fake-review detection, and joining 571M reviews to 48M-item metadata. Simple counts by category stay DuckDB-feasible.
- Sessionization and funnels (view → cart → purchase within 30-min gaps) are good Spark demos only at a scale DuckDB can't handle. REES46 is too small to be convincing, unless you synthetically upscale it (for example 10–50x by replaying with new user IDs and shifted timestamps). That is a common, honest technique if it is labelled as synthetic.

### Gaps
- Taobao UserBehavior figures (about 100M behaviors, 987,994 users, Nov–Dec 2017) could not be verified in this research. They are commonly cited from memory; check Alibaba Tianchi.
- No verified total download size (GB) for Amazon Reviews 2023.
- Criteo's exact current terms of use were not opened.

## 7. Laptop feasibility (Spark local mode vs cluster), DuckDB ceilings, and free-tier costs

### Takeaway
Raw size alone is a weak argument for Spark: DuckDB spills to disk and has run TPC-H at 100 TB on one large machine. What honestly forces Spark is the combination of (1) multi-TB semi-structured raw input that is CPU-bound to parse, (2) shuffles or joins whose working set exceeds one node, (3) iterative graph algorithms on billions of edges, (4) streaming or incremental MERGE into a lakehouse, and (5) Python/NLP UDFs at scale. Design the project around those workloads, not around "the data is big".

### Cited Findings
- DuckDB spills joins, GROUP BY, ORDER BY and windows to disk. On a 16 GB laptop it beat Spark in every run, including a 23 GB dataset larger than RAM. A 2026 comparison reports DuckDB running TPC-H 17x faster than Spark SQL on one laptop, and lists three places Spark still wins: more than one machine, Structured Streaming, and Delta UPDATE/DELETE/MERGE pipelines — [DEV: DuckDB vs Spark SQL in 2026](https://dev.to/aiexplore369zoho/duckdb-vs-spark-sql-in-2026-one-laptop-ran-tpc-h-17x-faster-than-spark-and-the-three-places-spark-1dip); [Tecyfy: DuckDB vs Spark](https://tecyfy.com/blog/duckdb-vs-spark)
- With a 1 GB memory cap, DuckDB beat an uncapped Spark run by about 3x on two queries (150M rows) — [DEV: DuckDB 2.0 vs Polars vs Spark, 4.5 GiB cap](https://dev.to/firfircelik/duckdb-20-vs-polars-vs-spark-on-one-machine-150m-rows-under-a-45-gib-cap-h38)
- On datasets under 20 GB, DuckDB was about 100x faster than Spark (Parquet, COUNT DISTINCT) — [Zach Wilson on X](https://x.com/Zachly/status/1970539322291192183). DuckDB scanned 1 TB of Parquet in under 2 minutes on a laptop (a simple scan) — [DataExpert: Processing 1 TB with DuckDB](https://blog.dataexpert.io/p/i-processed-1-tb-with-duckdb-in-30)
- Coiled (a Dask vendor) found Spark about 10x behind at small scale but about 5x ahead of DuckDB at 10 TB and above, "at a 10x hardware cost difference". DuckDB's 100 TB TPC-H on a large single instance took about 1.19 h, with some queries spilling 7 TB — [Tecyfy summary](https://tecyfy.com/blog/duckdb-vs-spark); [MotherDuck newsletter Oct 2025](https://motherduck.com/blog/duckdb-ecosystem-newsletter-october-2025/)
- A 3 GB Spark driver heap still produced a 7.51 GiB process, which illustrates the overhead of local mode — [DEV: DuckDB 2.0 vs Polars vs Spark](https://dev.to/firfircelik/duckdb-20-vs-polars-vs-spark-on-one-machine-150m-rows-under-a-45-gib-cap-h38)
- BigQuery: 1 TiB per month free, then $6.25/TiB, with a minimum of 10 MB billed per table — [BigQuery public datasets docs](https://docs.cloud.google.com/bigquery/public-data); [The $6.25/TB BigQuery trap](https://makroumi.hashnode.dev/catch-expensive-bigquery-sql)
- Common Crawl: free over HTTPS with no account; the S3 API needs an AWS account (us-east-1) — [CC Get Started](https://commoncrawl.org/get-started). OpenAlex S3 needs no account — [OpenAlex tutorial](https://help.openalex.org/tutorials/download-the-snapshot/)

### Inferences
Feasibility matrix (estimates, assuming a 16–32 GB laptop with 1–2 TB SSD and 100 Mbps–1 Gbps internet):

| Dataset / slice | Approx. size | DuckDB on laptop | Spark local mode | Needs cluster | Licence / access |
|---|---|---|---|---|---|
| Common Crawl full crawl | ~370 TiB raw | No | No | Yes (EMR in us-east-1) | Free; CC terms |
| Common Crawl host graph | 3.7–9.4B edges | Load yes; PageRank hard | Yes (GraphFrames; slow) | Comfortable | Free |
| Common Crawl URL index, 1 crawl | ~0.2 TiB Parquet | Yes | Yes | No | Free |
| Reddit full history | 3.1 TB zst (~15–30 TB raw est.) | No | Painful | Yes | ToS risk |
| Reddit 1 month comments | 38 GB zst | Borderline | Yes | No | ToS risk |
| GH Archive 2015–Sep 2025 | a few TB gz | Day by day only | Yes but slow (days) | Comfortable (EMR/Dataproc/Databricks) | Open; post-Oct-2025 degraded |
| GH Archive 1 year | ~0.8 TB gz / ~6 TB raw | Yes (incremental) | Yes | No | Same |
| Wikidata JSON + multi-year pageviews | 1.5 TB raw + multi-TB | Extraction yes; joins hard | Yes (use bz2) | Helpful | CC0 / CC BY-SA; free |
| OpenAlex + citation graph | ~750 GB compressed | Aggregates borderline | Yes | Helpful for graph | CC0; free S3 |
| S2 citations | 2.4B rows, ~255 GB comp. | Borderline | Yes | Helpful | Free API key; terms |
| Criteo 1TB | 342 GB comp. / >1 TB raw | Borderline | Yes | Helpful | CC BY-NC-SA |
| Amazon Reviews 2023 | 571M reviews (~200+ GB est.) | Counts yes; NLP slow | Yes | Helpful for NLP | Research use |
| REES46 / Taobao / MovieLens / HN / 1-month clickstream | 0.2–15 GB | Yes (best tool) | Overkill | No | Free |

- Download time is a hidden cost. 0.8 TB at 100 Mbps takes about 18 h (0.8e12 × 8 / 1e8 s); at 1 Gbps about 2 h. Multi-TB backfills are faster from cloud storage in the same region.
- Formats decide parallelism. Gzip and zstd files are not splittable (one task per file). GH Archive's ~90 MB hourly gz files parallelize well (but create many small files). A single 154 GB Wikidata .gz does not (use the bz2). Reddit's 38 GB .zst months do not (recompress first).
- Free compute options (Databricks Free Edition, GCP or AWS free credits, Dataproc Serverless) were not researched here. Treat cloud cost as a separate question.

### Gaps
- I found no independent benchmark that pins the size at which Spark overtakes a well-provisioned single node; the Coiled result is vendor-run.
- No verified pricing for EMR Serverless, Dataproc Serverless or Databricks Free Edition limits in this research.

## 8. Concrete multi-source project ideas in this domain that genuinely need Spark

### Takeaway
The strongest honest designs combine one huge, messy, semi-structured event source (GH Archive multi-year, Wikidata + pageviews, Common Crawl, Reddit) with smaller dimension sources through non-trivial keys, and include at least one graph or skew-heavy workload. In order of recommendation: (1) Wikipedia attention × knowledge graph (cleanest licence, live data); (2) open-source ecosystem health on GH Archive 2015–2025 (best "Spark-native" story, but the 2025–2026 degradation must be front and centre); (3) scholarly citation graph (OpenAlex + S2); (4) web-graph authority (Common Crawl host graph + Wikidata). Reddit-based designs carry ToS risk.

### Cited Findings
- GH Archive Spark portfolio precedents with skew, small-file, pruning and Delta MERGE experiments — [varunpatel11/github-events-spark](https://github.com/varunpatel11/github-events-spark); [yuntingkuma/gh-lakehouse-platform](https://github.com/yuntingkuma/gh-lakehouse-platform)
- Join-ready public sources: deps.dev in BigQuery (System/Name/Version) — [deps.dev BigQuery docs](https://docs.deps.dev/bigquery/); PyPI downloads in BigQuery (day-partitioned) — [Tyler Hillery](https://tylerhillery.com/blog/cost-effective-bq/); Hacker News in BigQuery — [Voltron Data](https://voltrondata.com/blog/making-big-data-feel-small-analysis-of-hacker-news-stories-with-bigquery-and-ibis)
- Wikidata (1.5 TB raw) — [wikidata-grep](https://github.com/togatoga/wikidata-grep); clickstream format — [Clickstream readme](https://dumps.wikimedia.org/other/clickstream/readme.html); mediawiki_history layout — [readme](https://ftp.acc.umu.se/mirror/wikimedia.org/other/mediawiki_history/readme.html)
- Common Crawl host graph of 240M nodes / 3.7B edges — [CC graphs May–Jul 2026](https://www.commoncrawl.org/blog/host--and-domain-level-web-graphs-may-june-and-july-2026); OpenAlex at about 755 GB — [science-as-data issue](https://github.com/science-as-data/openalex/issues/1)

### Inferences
**Idea A: Wikipedia attention × knowledge graph (recommended first).** Sources: hourly pageviews for all projects (2–5 years), monthly clickstream for 5–10 languages, the Wikidata JSON dump (bz2, ~1.5 TB raw), and mediawiki_history (edits). Keys: (project, normalized title) → Wikidata sitelinks → QID; page_id for edits. Heavy operations: Wikidata flattening (explode claims), a billions-of-rows pageview × QID join, Main Page/viral skew (salting/AQE), spike detection with windows, edit-vs-attention correlation, and PageRank on the clickstream graph (GraphFrames). Volume: multi-TB (estimate). Pros: CC0/CC BY-SA, free HTTPS, still updated monthly or daily, so it supports an incremental daily Spark job. Cons: pageview sizes unverified.

**Idea B: Open-source ecosystem health.** Sources: GH Archive 2015 – Sep 2025 (a few TB gz), deps.dev dependency graph (BigQuery export), PyPI downloads (pre-aggregated in BigQuery to project × day), Hacker News stories (github.com URLs), and optionally a Stack Exchange dump (tags; login and terms). Keys: repo.id/repo.name, package → repo via deps.dev, regex over HN URLs. Heavy operations: per-event-type JSON schemas, event-ID dedup, bot filtering, mega-repo skew, weekly repo × metric rollups (stars, PR merge latency, issue response time, bus factor), PageRank or "criticality" on the dependency graph, and an anomaly-detection DQ layer that catches the Oct-2025/Oct-2026 collapse. Cons: live data is unreliable after October 2025, and PyPI's heavy lifting happens in BigQuery.

**Idea C: Scholarly citation graph.** Sources: OpenAlex (~750 GB compressed, CC0, free S3) plus S2 citations (2.4B; free key). Keys: DOI, ORCID, ROR. Heavy operations: explode referenced_works into billions of edges, cross-source dedup on DOI, citation PageRank by field and year, co-authorship communities, and incremental MERGE of quarterly snapshots (SCD2). Pros: clean licence and stable releases.

**Idea D: Web authority graph.** Sources: Common Crawl host/domain graph (3.7–9.4B edges), URL index (1 crawl), a WET sample, and Wikidata P856 (official websites). Keys: reversed host / registered domain. Heavy operations: PageRank or harmonic centrality, language ID and MinHash dedup on WET, and joining domain rank to Wikidata entity types. Best run on EMR in us-east-1 for the graph step.

**Avoid as the primary Spark justification:** REES46, Taobao, MovieLens, single-month clickstream, and HN alone. They are DuckDB-sized and repeat the CoinCap "too small for Spark" problem.

### Gaps
- I did not verify end-to-end volumes for any combined design; all combined volumes are estimates.
- Whether GH Archive will recover or be fixed after the 2026-10-27 collapse is unknown, and it materially affects Idea B's live/incremental component.
