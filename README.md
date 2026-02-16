# DSBA 6190 Lab 2 Assets and Submission Package

This repository contains the runnable assets for the distributed computing assignment so the full lab can be executed and submitted.

## Included Assets

Core scripts and configs:

- `clean_trips.py` (Part 1 and Part 2 data cleaning pipeline)
- `Dockerfile` (container image for `trip-cleaner`)
- `cleaning-job.yaml` (indexed EKS job for month-based parallel processing)
- `spark_aggregations.py` (Part 3 EMR Spark job)
- `requirements.txt` (optional local Python dependencies)

Input data:

- `sample_trips.csv` (Part 1 local Docker validation)
- `trips_2023_01.csv`
- `trips_2023_02.csv`
- `trips_2023_03.csv`
- `zone_lookup.csv`

Submission helpers:

- `submission/submission-checklist.md`
- `submission/athena_tables.sql`
- `submission/athena_queries.sql`
- `submission/analysis-template.md`
- `submission/screenshots/README.md`

## Quick Local Validation

```bash
# 1) Build image
docker build -t trip-cleaner:latest .

# 2) Run cleaning test locally
docker run --rm -v "$PWD":/data trip-cleaner:latest \
  --input /data/sample_trips.csv \
  --output /data/cleaned_sample.parquet
```

Expected output includes:

- Input row count
- Rows dropped by null/outlier filters
- Final output row count

## AWS Upload Commands

```bash
aws s3 cp clean_trips.py s3://<your-bucket>/
aws s3 cp sample_trips.csv s3://<your-bucket>/
aws s3 cp trips_2023_01.csv s3://<your-bucket>/raw/month=01/
aws s3 cp trips_2023_02.csv s3://<your-bucket>/raw/month=02/
aws s3 cp trips_2023_03.csv s3://<your-bucket>/raw/month=03/
aws s3 cp spark_aggregations.py s3://<your-bucket>/scripts/
aws s3 cp zone_lookup.csv s3://<your-bucket>/reference/
```
