# twlab — Taiwan Market Data Platform

A self-hosted, FinLab-parity data platform for quantitative trading on the Taiwan
market: one collection pipeline feeding a `data.get("dataset:欄位")`-style research API.

## Language

### Data model

**Dataset**:
A named table of market data mirroring one FinLab dataset (e.g. `price`, `monthly_revenue`). The unit of scraping, scheduling, QA, and cataloging.
_Avoid_: table, collection, source

**Field**:
One column within a Dataset, named exactly as FinLab names it (usually Chinese, e.g. `收盤價`).
_Avoid_: column, metric

**Data Key**:
The string that addresses data through the API — `"dataset:field"` for value fields, bare `"dataset"` for Static Tables.
_Avoid_: path, identifier

**Wide Frame**:
A DataFrame indexed by date with one column per Stock ID — the shape every value-type Data Key resolves to.
_Avoid_: pivot table, matrix

**Event Table**:
A Dataset of dated Corporate Action records (除權息, 減資, 面額變更). Each Field is served as a Wide Frame indexed by the event date — sparse except on event days — exactly as FinLab serves `dividend_tse:除權息參考價`.
_Avoid_: log, list data

**Static Table**:
A Dataset served as one long table instead of Wide Frames, because its rows are not one value per Stock ID and date: `security_categories` (no time axis) and `inventory` (17 持股分級 per Stock ID and week).
_Avoid_: lookup, mapping

**Derived Dataset**:
A Dataset computed by ETL from other materialized Datasets (`etl:adj_*`, `fundamental_features`) instead of scraped. It has no Official Source and is due whenever one of its inputs publishes.
_Avoid_: view, computed table

**Frequency**:
The time granularity of a frame's index — daily, monthly, quarterly, or static — carried by every FinlabDataFrame and used by cross-frequency auto-alignment. Distinct from Cadence, which is about collection.
_Avoid_: period, resolution

**Stock ID**:
The exchange code string identifying a listed security (e.g. `2330`).
_Avoid_: symbol, ticker

**Catalog**:
The scraped FinLab field specification (`docs/finlab_catalog.json`) — 123 Datasets, 1,462 Fields with types, sizes, and history ranges. Defines what "done" means for coverage.
_Avoid_: schema doc, field list

**FinLab Parity**:
The acceptance bar for the platform: exact Data Keys and coverage matching the Catalog, such that a FinLab example strategy runs verbatim.

### Collection

**Official Source**:
The government or exchange origin a Dataset is scraped from (TWSE, TPEx, MOPS, TDCC, TAIFEX, 國發會, 央行). Every scraped Dataset has exactly one; the two exchanges' matching after-market files (TWSE for 上市, TPEx for 上櫃) count as one Official Source for a market-wide Dataset. Derived Datasets have none.
_Avoid_: provider, vendor, API

**Registry**:
The declarative index of all Datasets: Official Source, Cadence, Invariants, Backfill depth.
_Avoid_: config, manifest

**Cadence**:
When a Dataset is due for update, mirroring its Official Source's publication window (daily post-market, weekly, monthly disclosure window, quarterly). A source that cannot say whether a day is unpublished or a holiday is collected one day later.
_Avoid_: schedule, frequency

**Orchestrator**:
The scheduled process that walks the Registry and updates every Dataset that is due.
_Avoid_: cron job, runner

**Backfill**:
The one-time historical load of a Dataset to the maximum depth its Official Source archives — including legacy formats.

### Quality

**Invariant**:
A per-Dataset structural expectation (schema, row count vs Trading Calendar, value ranges, key uniqueness) checked on every scrape before data is published.

**Witness**:
A second official report that states a figure twlab already scraped from elsewhere (the open-data API, another department's daily table, a MOPS market-wide summary). It is only compared with published data, never collected, and no third party is involved.
_Avoid_: backup source, fallback

**Quarantine**:
The state of a scraped batch that failed an Invariant: it is held out, and the API keeps serving the last good version of the Dataset.

**Trading Calendar**:
The exchange's official trading days — the baseline for row-count Invariants and date alignment.

### Semantics

**Point-in-Time Alignment**:
Dating a fundamental value by when the market could first know it, not by the period it describes. The default behavior of the API for monthly and quarterly Datasets.
_Avoid_: lag, shift

**Statutory Deadline**:
The legal disclosure deadline used as the availability date under Point-in-Time Alignment — 月營收: 10th of the following month; 季報: 5/15, 8/14, 11/14, 3/31.

**Corporate Action**:
An event that breaks price-series continuity: 除權息, 減資, 面額變更.

**Adjusted Price**:
A back-adjusted (向後調整) OHLC series derived locally from raw prices plus Corporate Actions, exposed under the `etl:adj_*` Data Keys.
