# Manufacturing Production & Quality Analytics

An end-to-end data engineering project that ingests four manufacturing CSV files, cleans and validates them, and delivers production, machine, quality and downtime analytics through a dashboard. It is built with **Medallion Architecture (Bronze → Silver → Gold)** on **Databricks**.

![Architecture](Architecture.png)

---

## Table of Contents
1. [Project Overview](#project-overview)
2. [Business Problem](#business-problem)
3. [Tech Stack](#tech-stack)
4. [Repository Structure](#repository-structure)
5. [Source Data](#source-data)
6. [Pipeline Layers](#pipeline-layers)
7. [Data Quality Rules](#data-quality-rules)
8. [Orchestration](#orchestration)
9. [Dashboard](#dashboard)
10. [Business Questions Answered](#business-questions-answered)
11. [How to Run](#how-to-run)
12. [Results](#results)
13. [Assumptions](#assumptions)
14. [Key Learnings](#key-learnings)
15. [Future Improvements](#future-improvements)
16. [Author](#author)

---

## Project Overview

A manufacturing company runs several factories and production lines. Information about machines, production, quality inspections and downtime sits in four separate CSV files, and production teams combine them by hand.

This project automates that work. The pipeline:

- **Ingests** the four CSV files incrementally with Auto Loader (**Bronze**)
- **Cleans, standardizes and validates** every record, separating valid and rejected records with reasons (**Silver**)
- **Aggregates** the valid records into four analytics tables (**Gold**)
- **Orchestrates** the run with Databricks Workflows
- **Reports** the results in a three-page AI/BI dashboard

## Business Problem

The source files can contain data quality issues that make reporting unreliable:

| Data issue | Business impact |
|---|---|
| Missing machine or production identifiers | Records cannot be reliably connected |
| Duplicate production records | Production metrics may be overstated |
| Inconsistent factory and product information | Reporting becomes unreliable |
| Invalid production quantities | Production calculations become incorrect |
| Invalid dates and timestamps | Time-based reporting becomes unreliable |
| Defective units greater than inspected units | Quality metrics become inaccurate |
| Invalid downtime duration | Downtime reporting becomes unreliable |

The goal is a repeatable pipeline that prepares reliable records for manufacturing analytics.

## Tech Stack

| Component | Used for |
|---|---|
| Databricks | Development and execution platform |
| PySpark | Transformation logic |
| Delta Lake | Table storage |
| Auto Loader (`cloudFiles`) | Incremental CSV ingestion |
| Lakeflow Spark Declarative Pipelines | Declarative pipeline for Bronze, Silver and Gold |
| Databricks Workflows | Scheduling and orchestration |
| Databricks AI/BI Dashboard | Reporting on the Gold tables |
| Unity Catalog volume | Landing location for source files |

## Repository Structure

```
manufacturing-production-quality-analytics/
├── README.md
├── Bronze_manufacturing_sdp.py        # Bronze layer: Auto Loader ingestion
├── Silver_manufacturing_sdp.py        # Silver layer: cleansing and validation
├── Gold_manufacturing_sdp.py          # Gold layer: analytics tables
├── machines.csv                       # Source data
├── production.csv                     # Source data
├── quality_inspections.csv            # Source data
├── machine_downtime.csv               # Source data
├── Architecture.png                   # Solution architecture
├── pipeline.png                       # Pipeline dependency graph
├── pipeline_run.png                   # Successful pipeline run
├── workflow.png                       # Databricks Workflow
├── Production overview.png            # Dashboard page 1
├── Machine Performance.png            # Dashboard page 2
└── Quality & Downtime Analysis.png    # Dashboard page 3
```

## Source Data

Four CSV files, joined on machine and production identifiers.

| File | Content | Key |
|---|---|---|
| `machines.csv` | Machine master data: factory, production line, type, status, ideal capacity | `machine_id` |
| `production.csv` | Production activity: product, shift, planned/run/downtime minutes, units | `production_id` |
| `quality_inspections.csv` | Inspected, defective and good units, defect type, result | `inspection_id` |
| `machine_downtime.csv` | Downtime start/end, duration, reason, maintenance flag | `downtime_id` |

**Relationships**
- `machines.machine_id` → `production.machine_id`
- `production.production_id` → `quality_inspections.production_id`
- `production.production_id` → `machine_downtime.production_id`
- `machines.machine_id` → `machine_downtime.machine_id`

A machine can have many production and downtime records, and a production record can have several inspections.

## Pipeline Layers

![Pipeline dependency graph](Pipeline%20dependency%20graph.png)

### 🥉 Bronze: raw ingestion
Code: `Bronze_manufacturing_sdp.py`
- Auto Loader reads all four CSV files from the landing volume
- Every column is kept as a **string** with no trimming or fixing
- Adds `ingestion_timestamp` and `source_file_name`
- Tables: `bronze_machines`, `bronze_production`, `bronze_quality_inspections`, `bronze_machine_downtime`

### 🥈 Silver: cleansing and validation
Code: `Silver_manufacturing_sdp.py`

For each source, the pipeline creates three tables:

1. `silver_*_validated`: all records with `validation_reason` and `record_status`
2. `silver_*`: valid records only
3. `silver_*_rejected`: rejected records with the reasons and a `rejected_timestamp`

Building the valid and rejected tables from one staging table avoids repeating the cleaning logic in two branches.

**Standardization:** trim text fields; title case for machine, factory, product, category, defect type and downtime reason; upper case for shift name; dates, timestamps and numbers cast to proper types; maintenance flag converted to Boolean.

**Reconciliation rule:** Bronze records = valid records + rejected records.

### 🥇 Gold: manufacturing analytics
Code: `Gold_manufacturing_sdp.py`

| Table | Purpose |
|---|---|
| `gold_daily_production` | Production by day, factory and product, with output vs ideal % |
| `gold_machine_performance` | Output, run minutes, downtime and performance % per machine |
| `gold_quality_analysis` | Inspected, defective and good units and defect rate by product and defect type |
| `gold_downtime_analysis` | Downtime minutes and events by machine, reason and maintenance need |

**Metric definitions**

| Metric | Definition |
|---|---|
| Output vs ideal % | Actual units ÷ ideal units × 100 |
| Defect rate % | Defective units ÷ inspected units × 100 |
| Total downtime | Sum of `downtime_minutes` |
| Total production runs | Count of production records |

Percentage calculations handle zero denominators.

## Data Quality Rules

Records that fail any rule go to the matching `_rejected` table with all failed reasons. They are not silently dropped.

**Machines**
- `machine_id`, `machine_name`, `factory_id` not empty
- `installation_date` valid
- `ideal_units_per_hour` non-negative
- `machine_id` unique

**Production**
- `production_id` and `machine_id` not empty
- `production_date` valid
- `units_produced`, `ideal_units` and all minute values non-negative
- Production timestamps valid, and `production_end` later than `production_start`
- `production_id` unique

**Quality inspections**
- `inspection_id` and `production_id` not empty
- `inspection_date` valid
- `inspected_units` greater than zero
- `defective_units` and `good_units` non-negative
- `defective_units` not greater than `inspected_units`
- `inspected_units` = `defective_units` + `good_units`
- `inspection_id` unique

**Machine downtime**
- `downtime_id` and `machine_id` not empty
- Downtime timestamps valid, and `downtime_end` later than `downtime_start`
- `downtime_minutes` non-negative
- `maintenance_required` a recognized Boolean value
- `downtime_id` unique

Duplicate keys: every occurrence of a duplicated key is rejected.

## Orchestration

![Workflow](Workflow.png)

A Databricks Workflow named `manufacturing_analytics_workflow` runs:

1. **Pipeline task:** executes the Lakeflow pipeline (Bronze, Silver, Gold)
2. **Validation task:** checks row counts across all tables, only if the pipeline succeeds
3. **Confirmation:** confirms successful execution

![Pipeline run](Pipeline%20run.png)

## Dashboard

A three-page Databricks AI/BI dashboard built on the Gold tables.

### Page 1: Production Overview
KPIs: total units produced, total ideal units, output vs ideal %, total production runs. Charts: daily trend, production by factory, product and product category.

![Production Overview](Production%20Overview.png)

### Page 2: Machine Performance
KPIs: total machines, units produced, run minutes, downtime minutes. Charts: machine-wise output, performance %, production line performance, machine-wise downtime.

![Machine Performance](Machine%20Performance.png)

### Page 3: Quality and Downtime Analysis
KPIs: inspected, defective and good units, defect rate %. Charts: defects by product, defect type distribution, downtime by reason, machine-wise downtime.
![Quality and Downtime Analysis](Quality%20and%20Downtime%20Analysis.png)

**Filters:** production date, factory, product category, machine, production line, defect type and downtime reason, applied only to datasets that contain the field.

## Business Questions Answered

| # | Question | Source |
|---|---|---|
| 1 | How many units were produced? | `gold_daily_production` |
| 2 | What is actual output compared with ideal production? | `gold_daily_production` |
| 3 | Which factory produced the highest output? | `gold_daily_production` |
| 4 | Which product category contributes the most production? | `gold_daily_production` |
| 5 | Which machine produced the highest output? | `gold_machine_performance` |
| 6 | Which machines have the highest downtime? | `gold_machine_performance` |
| 7 | What is the overall defect rate? | `gold_quality_analysis` |
| 8 | Which defect type occurs most frequently? | `gold_quality_analysis` |
| 9 | Which products have the highest defective units? | `gold_quality_analysis` |
| 10 | What are the major reasons for downtime? | `gold_downtime_analysis` |
| 11 | How many records were rejected? | Silver rejected tables |
| 12 | How much source data was successfully processed? | Bronze and Silver reconciliation |

## How to Run

1. **Create the environment** by running this SQL in Databricks:

   ```sql
   CREATE CATALOG IF NOT EXISTS manufacturing;
   CREATE SCHEMA IF NOT EXISTS manufacturing.default;
   CREATE SCHEMA IF NOT EXISTS manufacturing.manufacturing_schema;
   CREATE VOLUME IF NOT EXISTS manufacturing.manufacturing_schema.landing;
   ```

2. **Upload the data:** upload the four CSV files to `/Volumes/manufacturing/manufacturing_schema/landing/`
3. **Create the pipeline:** in **Jobs & Pipelines**, create a pipeline named `Manufacturing Production & Quality Analytics`, language Python, target catalog `manufacturing`, target schema `default`
4. **Add the source files:** add `Bronze_manufacturing_sdp.py`, `Silver_manufacturing_sdp.py` and `Gold_manufacturing_sdp.py`
5. **Run:** start the pipeline in triggered mode and wait for all tables to complete
6. **Validate:** check that Bronze = Valid + Rejected for every source, for example:

   ```sql
   SELECT
     (SELECT COUNT(*) FROM manufacturing.default.bronze_production) AS bronze_records,
     (SELECT COUNT(*) FROM manufacturing.default.silver_production) AS valid_records,
     (SELECT COUNT(*) FROM manufacturing.default.silver_production_rejected) AS rejected_records;
   ```

7. **Workflow:** create the job `manufacturing_analytics_workflow` with the pipeline task, then a validation task
8. **Dashboard:** build the AI/BI dashboard on the four Gold tables

> **Note:** the code expects dates as `yyyy-MM-dd` and timestamps as `yyyy-MM-dd HH:mm:ss`. If your files use other formats, update the parsing patterns in the Silver layer.

## Results

> Fill these in after your final run.

| Metric | Value |
|---|---|
| Bronze records (machines / production / inspections / downtime) | [n] / [n] / [n] / [n] |
| Valid Silver records | [n] / [n] / [n] / [n] |
| Rejected records | [n] / [n] / [n] / [n] |
| Total units produced | [n] |
| Output vs ideal % | [n]% |
| Overall defect rate | [n]% |
| Top downtime reason | [reason] |

## Assumptions

| Item | Assumption |
|---|---|
| Keys | `machine_id`, `production_id`, `inspection_id` and `downtime_id` are unique in their files |
| Date and timestamp formats | `yyyy-MM-dd` and `yyyy-MM-dd HH:mm:ss` |
| Relationships | Production and inspections link through `production_id` |
| Load pattern | New files are appended to the landing location |

## Key Learnings

- Keeping Bronze raw makes the pipeline easier to debug and trust
- One validated staging table feeding both valid and rejected tables avoids duplicated logic
- Rejecting every occurrence of a duplicate key and recording the reason keeps metrics from being overstated
- Gold reconciliation against Silver confirms that joins do not lose or duplicate records
- Declarative pipelines resolve dependencies automatically, so the code stays focused on the transformations

## Future Improvements

- Scheduled runs with failure alerts
- Reconciliation report that includes all rejected tables
- Power BI version of the dashboard
- Expectations-based data quality monitoring

## Author

**kale.Divya sree**
GitHub: https://github.com/divyasreesree725-boop
LinkedIn: https://www.linkedin.com/in/divya-sree-kale-692673331
