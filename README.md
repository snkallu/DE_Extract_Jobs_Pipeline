# DE Extract Jobs Pipeline

This is a personal data engineering practice project where I built a local job data pipeline using:
- Python
- Adzuna API
- RemoteOK API
- DuckDB
- Polars
- Medallion Architecture (Bronze / Silver / Gold)
The goal was to practice building a structured data pipeline locally without relying on cloud platforms or IDEs


## Architecture

### Bronze
- Raw job data ingested from APIs
- Stored as JSONL files
- Source: Adzuna & RemoteOK

### Silver
- Unified schema across sources
- Cleaned & normalized columns
- Datetime parsing with timezone handling
- Stored as Parquet

### Gold
Analytics-ready aggregates:
- Top companies by number of postings
- Monthly hiring trends
- Top skills (based on structured tags)
