# Subscriber Usage & Churn Analytics

End-to-end data engineering project on Databricks for a telecom operator.

## Tools
Databricks, PySpark, Delta Lake, Lakeflow Spark Declarative Pipelines, Databricks Workflows, AI/BI Dashboard

## Architecture
4 CSV files -> Bronze -> Silver (valid + rejected) -> Gold -> Dashboard

## What I built
- Bronze: raw ingestion of 4 CSV files with Auto Loader
- Silver: cleaning, validation, duplicate checks, valid and rejected tables
- Gold: 4 analytics tables (churn, usage, tickets, churn drivers)
- Lakeflow pipeline with 20 tables
- Workflow: pipeline run followed by a validation notebook
- AI/BI dashboard with 3 pages

## Key results
- 857 valid subscribers, 152 churned (churn rate 17.74%)
- Chennai has the highest churn (27.11%)
- Subscribers with 3 or more tickets churn at 36.75%, against 5.68% with no tickets
- ARPU: 574.46 per subscriber-month

## Files
- Bronz_code.py
- silver_code.py
- gold_code.py
- telecom_validation.py

## Screenshots
![Churn Overview](dashboard_page1.png)
![Usage and Revenue](dashboard_page2.png)
![Support and Churn Drivers](dashboard_page3.png)
![Pipeline](pipeline_graph.png)
![Workflow](workflow_run.png)
