# Lab 2 Submission Checklist

Use this file to verify all required evidence is present before submitting.

## Part 1

- [ ] `Dockerfile`
- [ ] `clean_trips.py`
- [ ] Screenshot of `docker run` output with input/dropped/final counts
- [ ] Screenshot of ECR `trip-cleaner:latest` image

## Part 2

- [ ] `cleaning-job.yaml`
- [ ] Screenshot of `kubectl get jobs` with successful completions
- [ ] Screenshot of `aws s3 ls s3://<bucket>/cleaned/ --recursive`

## Part 3

- [ ] `spark_aggregations.py`
- [ ] Screenshot of EMR step status = `Completed`
- [ ] Screenshot of S3 listing for both `hourly/` and `daily_summary/`

## Part 4

- [ ] DDL statements for `hourly_trips` and `daily_summary`
- [ ] Query screenshots for A, B, and C (with Data scanned + Run time)
- [ ] 8-12 sentence analysis (trip patterns, partition impact, Athena vs EMR)

## Final Cleanup Confirmation

- [ ] EKS cluster deleted
- [ ] EMR cluster terminated
- [ ] EC2 Docker-build instance stopped/terminated
