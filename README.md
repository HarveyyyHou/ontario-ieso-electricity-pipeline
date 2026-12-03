# Ontario Electricity Data Pipeline

Ontario publishes electricity prices, demand estimates, and generator reports in separate files throughout the day. This project brings those reports together in a Power BI dashboard so readers can explore price changes, compare day-ahead and real-time prices, and examine demand alongside reported generation.

The pipeline runs on Azure. Python collects and validates the reports; Databricks prepares the analytical tables; Power BI presents the results. It is a portfolio project with working collection, recovery, and reporting code. Collection is run in bounded batches to control spending, and the recurring schedule is kept stopped.

## What the dashboard answers

- How did electricity prices change over the selected day?
- How do this week's observed prices and demand compare with the same periods last week?
- How far did real-time prices differ from the prices established the day before?
- How does reported generation vary by fuel and facility?
- Which dates and periods have usable data, and where are there gaps?

Wholesale prices are expressed in Canadian dollars per megawatt-hour (CAD/MWh); demand and generation measurements use megawatts (MW). These are wholesale market reports, not household electricity bills. Relationships between demand, generation, and price are descriptive; this project does not establish their causes.

## Power BI report

The [Power BI project](powerbi/milestone8/IESO/IESO.pbip) contains six pages:

| Page | Purpose |
| --- | --- |
| Market Overview | Prices and Ontario demand for a selected delivery date |
| This Week | Daily and hourly patterns, peaks, reported fuel output, and available data |
| This Week vs Last Week | Comparisons using matching weekdays and available periods |
| Real Time vs Day Ahead | Hourly price differences at the same pricing location |
| Demand and Generation | Demand, reported generation, and facility-level measurements |
| Pipeline Health | Data coverage and recorded processing results |

The report uses **Import mode**: Power BI works with a copy of the exported data, so ordinary report viewing does not require a running Databricks SQL warehouse. Getting a new export or refreshing a direct Databricks import can require compute. There is no public, continuously updated dashboard service associated with this repository.

The reporting tools currently limit an export to 14 consecutive delivery dates. The portfolio collection goal is at least 15 consecutive complete dates; a two-week reporting window is selected from those dates. Fifteen arbitrary consecutive dates do not necessarily contain two complete Monday–Sunday calendar weeks, so the selected window and any partial weeks must be shown explicitly.

## Data sources

All source data comes from the [Independent Electricity System Operator (IESO)](https://www.ieso.ca/en/Power-Data/Data-Directory), which operates Ontario's electricity market. The selected reports are available from its [public report server](https://reports-public.ieso.ca/public/).

| Source | Granularity | Use in this project |
| --- | --- | --- |
| [Real-Time Energy LMP](https://reports-public.ieso.ca/public/RealtimeEnergyLMP/) | Five-minute prices at each reported pricing location | Daily price patterns, volatility, and hourly real-time averages |
| [Real-Time Totals](https://reports-public.ieso.ca/public/RealtimeTotals/) | Five-minute system quantities | Ontario Demand and related system measurements |
| [Day-Ahead Hourly Energy LMP](https://reports-public.ieso.ca/public/DAHourlyEnergyLMP/) | Hourly prices by location | Comparison with real-time prices for the same delivery hour |
| [Generator Output and Capability](https://reports-public.ieso.ca/public/GenOutputCapability/) | Hourly facility reports | Reported generation by facility and fuel |

**LMP**, or locational marginal price, is the wholesale price at a particular market location. Prices can differ between locations because of transmission losses and congestion. Ontario Demand in the selected Real-Time Totals report is the operational forecast used by the real-time calculation engine for the upcoming interval; it is not substituted with the CSV's Total Load field.

Real-Time Totals uses both CSV and XML. The XML supplies Ontario Demand, which is joined to the matching CSV by delivery date, hour, and interval. Generator XML is also converted to a prepared CSV. The original files are retained, while downstream processing uses the prepared data.

The generator report covers the facilities included by IESO, including its stated capacity threshold; it is not a census of all electricity production in Ontario. Missing measurements remain missing. For wind and solar, forecast and available-capacity fields have different meanings from the capability fields used for other fuel types.

Delivery dates and hours use the source's fixed **EST (UTC−05:00)** convention. Hour 24 is the last hour of its delivery date. Collection timestamps are stored separately from the market periods they describe.

## How the pipeline works

```mermaid
flowchart TD
    IESO["IESO public reports"] --> Function["Python collection and validation"]
    ADF["Azure Data Factory"] --> Function
    Function --> Raw["ADLS: original and prepared files"]
    Function --> Kafka["Event Hubs: real-time observations"]
    Kafka --> RT["Databricks: real-time processing"]
    Raw --> Recovery["Archive recovery and hourly-file processing"]
    ADF --> Job["One Databricks job per batch"]
    Job --> RT
    Job --> Recovery
    RT --> Delta["Bronze, Silver and Gold Delta tables"]
    Recovery --> Delta
    Delta --> Export["Bounded SQL query or CSV export"]
    Export --> BI["Power BI Import model"]
```

The real-time feeds travel through Event Hubs' Kafka-compatible interface. Day-ahead and generator reports are processed from archived files. Real-time archives also provide a recovery path when messages are unavailable or a processing run was interrupted.

| Component | Responsibility |
| --- | --- |
| Azure Data Factory | Plan the batch, call collection/publication, enforce dependencies, and invoke the processing job |
| Azure Functions / Python | Download reports, check their contents, retain source versions, and publish accepted real-time observations |
| ADLS Gen2 | Store original reports, prepared files, analytical data, and recovery information |
| Event Hubs | Buffer real-time observations through a managed Kafka-compatible endpoint |
| Databricks / PySpark / SQL | Reconcile inputs, remove repeated deliveries, apply corrections, and build reporting tables |
| Delta Lake / Unity Catalog | Store versioned analytical tables and control access to them |
| Power BI Desktop | Explore the exported reporting data through six report pages |

The three table layers separate responsibilities: **Bronze** retains ingested deliveries, **Silver** contains typed and validated observations, and **Gold** contains the facts and summaries used for reporting. This makes it possible to inspect source deliveries without mixing them with dashboard calculations.

## Engineering decisions

**Batch execution with a streaming interface.** Event Hubs and Spark Structured Streaming demonstrate event ingestion, but the consumer uses bounded processing rather than an always-running cluster. ADF starts one Databricks job for each completed collection batch.

**Files remain recoverable.** Original reports are stored by content hash. A corrected report is retained as another version, while identical files reuse the existing archive. Prepared Totals data records both its CSV and XML sources.

**Publication progress is saved.** Real-time observations are published in acknowledged transactions of at most 1,000 events. Batch 8.5 groups several transactions into one Function invocation, reducing repeated ADF control activities. A shared time budget and a maximum transaction count bound each invocation.

**Recovery does not assume exactly-once delivery.** An interruption after delivery but before its progress write can cause the same observations to be delivered again. Deterministic identifiers and downstream deduplication handle those repeated deliveries. Leases and conditional updates protect publication progress from overlapping invocations.

**Corrections are revisited.** Automatic planning selects up to two new completed dates after its progress cursor and also revisits the preceding date. For two new dates, that means 150 report tasks across three dates: 100 for new data and 50 for the revision date. The cursor advances only after successful processing and batch completion. It is a planning watermark, not proof that every historical date is complete.

## Data quality and recovery

The code checks source-specific headers, dates, numeric values, duplicate keys, and report metadata. Real-Time Totals requires matching CSV/XML keys and agreement between shared measurements. Rejected files are retained for investigation instead of silently entering the reporting tables.

Databricks reconciles expected observations with processed records and checks time coverage. Source revisions are handled separately from repeated deliveries. Failed batches keep their report inventory and stage progress so recovery can reuse successful work.

A successful job alone is not a complete data-quality claim. Daily checks distinguish:

- The expected time grid: 288 five-minute slots or 24 hourly slots.
- Coverage for the selected pricing location and the facilities actually reported.
- Null measurements, duplicate keys, and unmatched comparison periods.
- Missing dates versus genuine zero values.

An entity that is entirely absent cannot be discovered merely by counting entities that appeared. Portfolio results therefore state the selected location, dates, and reported generation scope. Any supplementary data collected locally is identified separately from Azure-processed data.

## Measured performance and cost

The following records compare two successful one-day development runs with 50 report tasks, before and after Batch 8.5:

| Measure | Before | After | Observed change |
| --- | --- | --- | --- |
| Total pipeline runtime | 1 h 40 min 06 s | 56 min 06 s | 44.0% lower |
| Collection and publication time | 87 min 15 s | 43 min 15 s | 50.4% lower |
| Total Azure expenditure on the collection day | CA$7.59, Nov 23 | CA$4.52, Dec 1 | 40.4% lower |

These are observed development results, not a guaranteed benchmark for a fresh dataset, a different date range, or a larger batch. Source revisions, previously published reports, retries, and service startup can change the workload. Daily expenditure includes background infrastructure and any other activity that day; it is not an isolated per-run invoice.

The observed standing cost is approximately **CA$2.75/day**, mainly networking and Event Hubs capacity. Subtracting that reference background cost gives estimated additional expenditure of CA$4.84 versus CA$1.77; those differences are estimates. Stopping ADF schedules does not stop NAT Gateway or provisioned Event Hubs capacity from billing.

The project targets a finite portfolio dataset rather than indefinite daily collection. SQL warehouses are used for bounded export/verification sessions and stopped afterward. Runtime improvements do not establish that the standing infrastructure cost has fallen.

## Repository guide

| Path | Contents |
| --- | --- |
| [functions/ieso_ingest](functions/ieso_ingest/) | Collection, source validation, publication, and durable batch control |
| [adf](adf/) | Pipeline definitions, linked services, and the stopped schedule proposal |
| [databricks/milestone4](databricks/milestone4/) | Real-time Bronze/Silver processing and archive recovery |
| [databricks/milestone5](databricks/milestone5/) | Real-time Gold facts and summaries |
| [databricks/milestone6](databricks/milestone6/) | Day-ahead and generator processing |
| [databricks/milestone7](databricks/milestone7/) | The consolidated batch job and processing reconciliation |
| [powerbi/milestone8](powerbi/milestone8/) | Power BI project, reporting SQL, export tools, and report checks |
| [tools](tools/) | Local/operator commands, dependency packaging, and deployment audits |
| [schemas](schemas/) | Event contracts |
| [tests](tests/) | Offline tests and optional Spark/Delta integration checks |

Folder milestone numbers reflect development order; the folders together form the current pipeline. This repository does not currently contain a GitHub Actions deployment workflow or a complete infrastructure deployment template.

## Reproducing the workflow

The cloud path requires an Azure subscription with sufficient credit, ADLS Gen2, an Azure Function App, ADF, Kafka-compatible Event Hubs, and a Unity Catalog-enabled Databricks workspace. Existing service identities, permissions, storage locations, and job parameters must match the deployment. This is not a one-click installer.

Local development uses Python 3.12, Git, and the modern Databricks CLI. Install the pinned Python dependencies and run the offline checks from the repository root:

```powershell
python -m venv .venv-m4
& .\.venv-m4\Scripts\python.exe -m pip install -r functions/ieso_ingest/requirements.txt
& .\.venv-m4\Scripts\python.exe -m unittest discover -s tests -v
```

The optional Spark/Delta integration tests require their stated local dependencies and can be skipped by the default offline suite. Passing the offline suite does not establish that cloud permissions, source availability, or deployed code are correct.

For a cloud reproduction, configure the service identities and storage access first, then deploy the Function code, the [Databricks batch job](databricks/milestone7/databricks.yml), and the ADF definitions with linked services pointing to those resources. Check the dated IESO files before submitting a completed delivery-date window. Verify the resulting Gold tables before exporting data with [the reporting tools](powerbi/milestone8/m8.py) and opening the Power BI project. The job configuration, source schemas, reporting queries, and offline tests are versioned; credentials and the local CSV exports are not included. A fresh clone therefore needs verified exports before it can reproduce the populated dashboard.

For the bounded automatic demonstration, [tools/ieso_m86.py](tools/ieso_m86.py) provides separate commands to inspect state, record an explicit planning anchor, preview the existing planner locally, validate public source files, submit one existing ADF pipeline run, and inspect completion. Only its `anchor` and `run` commands write Azure state, and both require `--execute`. A recorded planning anchor is a collection-window boundary, not a claim that the anchor date was previously collected. The previous cursor is retained in the same table's audit record.

Run `python tools/ieso_m86.py --help` for its commands. Use the project-specific operating instructions to select dates and configure authentication. The helper uses an already authenticated Azure CLI session for cloud operations; it never attempts interactive Azure login. Public-source checks run locally and do not ingest data into Azure. The scheduled trigger remains stopped.

Other entry points are [tools/ieso_client.py](tools/ieso_client.py) for collection/reconciliation, [tools/ieso_kafka.py](tools/ieso_kafka.py) for publication/readback, and [tools/ieso_m8.py](tools/ieso_m8.py) for reporting exports. Credentials, local settings, downloaded evidence, and dependency archives belong outside public commits.

## References

- [IESO Data Directory](https://www.ieso.ca/en/Power-Data/Data-Directory), [public reports](https://reports-public.ieso.ca/public/), and [Terms of Use](https://www.ieso.ca/terms-of-use)
- [Real-Time Totals definition](https://reports-public.ieso.ca/docrefs/helpfile/RealtimeTotals_h1.pdf)
- [Generator Output and Capability definition](https://reports.ieso.ca/docrefs/helpfile/GenOutputCapability_h4.pdf)
- [Azure Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/introduction)
- [Event Hubs for Apache Kafka](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview)
- [Azure Databricks](https://learn.microsoft.com/en-us/azure/databricks/introduction/)
- [Power BI Import and DirectQuery](https://learn.microsoft.com/en-us/power-bi/connect-data/desktop-use-directquery)
- [Reference project: Azure cloud data pipeline and EDA](https://github.com/Smars-Bin-Hu/azure-cloud-datapipeline-EDA), used as inspiration for presenting architecture, code, and analytical outputs
