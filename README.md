# Shopping Behavior Lakehouse (Databricks + PySpark)

## Overview
End-to-end data engineering project built on Databricks using the Medallion Architecture:
- **Bronze**: incremental ingestion (dedupe insert-only)
- **Silver**: incremental clean + dedupe + MERGE (upsert)
- **Gold**: overwrite marts for analytics
- **Data Quality**: checks with logging to monitoring tables
- **Workflow Job**: orchestrates Bronze → Silver → Quality → Gold
- **Dashboard**: built from Gold tables

## Tech Stack
- Databricks
- PySpark
- Delta Lake
- Databricks Workflows (Jobs)
- Databricks SQL Dashboard

## Data Model
### Bronze
`workspace.shopping_bronze_schema.shopping_behavior_bronze`

### Silver
`workspace.shopping_silver_schema.shopping_behavior_silver`

### Gold
- `workspace.shopping_gold.kpis_overall`
- `workspace.shopping_gold.category_performance`
- `workspace.shopping_gold.subscriber_impact`
- `workspace.shopping_gold.customer_segments`

### Monitoring
- `workspace.shopping_monitoring.data_quality_results`

## Pipeline Steps
1. **01_bronze_incremental**: reads source table and merges into Bronze using row hash
2. **02_silver_incremental**: processes only new Bronze rows using watermark logic and MERGE into Silver
3. **04_quality_checks_with_logging**: validates Silver and logs results; fails pipeline on critical issues
4. **03_gold_overwrite**: rebuilds Gold marts from Silver

## How to Run
1. Import notebooks into Databricks
2. Create a Workflow Job with task dependencies:
   Bronze → Silver → Quality → Gold
3. Run the job
4. Open the Dashboard to view KPIs and insights

## Dashboard
See: `screenshots/dashboard.png`

## Workflow
See: `screenshots/job_workflow.png`
