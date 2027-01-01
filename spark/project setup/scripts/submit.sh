#!/usr/bin/env bash
set -euo pipefail

ENVIRONMENT="${1:-prod}"

# Set these coordinates to versions compatible with the cluster's Hadoop
# distribution. Do not blindly use a connector version from another cluster.
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "daily-sales-${ENVIRONMENT}" \
  --conf spark.sql.sources.partitionOverwriteMode=dynamic \
  --conf spark.sql.shuffle.partitions=400 \
  src/etl/jobs/daily_sales.py --env "${ENVIRONMENT}"
