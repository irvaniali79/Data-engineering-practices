# Full PySpark Project Setup & Schema

A production-oriented PySpark ETL skeleton covering project structure, dependencies, S3A authentication, configuration, jobs, submission, and tests.

## 1. Project structure

```text
pyspark-etl/
├── pyproject.toml
├── requirements.txt
├── README.md
├── conf/
│   ├── dev.yaml
│   └── prod.yaml
├── src/
│   └── etl/
│       ├── __init__.py
│       ├── config.py
│       ├── session.py
│       ├── io.py
│       ├── transforms.py
│       └── jobs/
│           ├── __init__.py
│           └── daily_sales.py
├── tests/
│   ├── conftest.py
│   └── test_transforms.py
└── scripts/
    └── submit.sh
```

### Design rules

- `session.py` owns SparkSession creation and S3A configuration.
- `transforms.py` contains DataFrame-in/DataFrame-out business logic only.
- `jobs/*.py` orchestrate read → transform → write → stop.
- Configuration lives outside application code in YAML, selected by environment.
- Never commit credentials; use workload IAM roles in production.

## 2. Dependencies

### requirements.txt

```text
pyspark==3.5.1
pyyaml==6.0.1
pytest==8.2.0
```

### pyproject.toml

```toml
[project]
name = "etl"
version = "0.1.0"
requires-python = ">=3.10"
dependencies = ["pyspark==3.5.1", "pyyaml==6.0.1"]

[project.optional-dependencies]
dev = ["pytest==8.2.0"]

[tool.pytest.ini_options]
pythonpath = ["src"]
```

If the cluster does not bundle the S3A connector, provide a compatible `hadoop-aws` dependency at submission time. Its version must match the Hadoop version used by the Spark distribution.

## 3. Configuration

### conf/prod.yaml

```yaml
spark:
  app_name: daily-sales
  master: null
  auth: instance_profile # instance_profile | env | default_chain
  s3_endpoint: null

paths:
  input: s3a://my-bucket/raw/sales/
  output: s3a://my-bucket/curated/sales/

write:
  format: parquet
  compression: snappy
  partition_by: [year, month]
  mode: overwrite
```

### conf/dev.yaml

```yaml
spark:
  app_name: daily-sales-dev
  master: "local[*]"
  auth: env
  s3_endpoint: null

paths:
  input: s3a://my-bucket/raw/sales/
  output: /tmp/curated/sales/

write:
  format: parquet
  compression: snappy
  partition_by: [year, month]
  mode: overwrite
```

## 4. Core modules

### src/etl/config.py

```python
from __future__ import annotations

import os
from pathlib import Path

import yaml


def load_config(env: str | None = None) -> dict:
    env = env or os.getenv("ETL_ENV", "dev")
    path = Path(__file__).resolve().parents[2] / "conf" / f"{env}.yaml"
    with path.open(encoding="utf-8") as file:
        return yaml.safe_load(file)
```

### src/etl/session.py

Centralized SparkSession and S3A configuration. Prefer the AWS SDK credential provider chain or platform-provided IAM role integration. Provider class names vary across Hadoop/AWS SDK generations and managed platforms, so configure the provider supported by the cluster rather than hard-coding a legacy class universally.

```python
from __future__ import annotations

import os

from pyspark.sql import SparkSession

H = "spark.hadoop."


def build_spark(
    app_name: str,
    *,
    master: str | None = None,
    auth: str = "default_chain",
    s3_endpoint: str | None = None,
) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)

    if master:
        builder = builder.master(master)

    builder = builder.config(
        H + "fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    )

    if s3_endpoint:
        builder = builder.config(H + "fs.s3a.endpoint", s3_endpoint)

    if auth == "static":
        # Local development only. Never commit keys or log them.
        builder = builder.config(
            H + "fs.s3a.access.key",
            os.environ["AWS_ACCESS_KEY_ID"],
        ).config(
            H + "fs.s3a.secret.key",
            os.environ["AWS_SECRET_ACCESS_KEY"],
        ).config(
            H + "fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    elif auth == "env":
        builder = builder.config(
            H + "fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        )
    elif auth in {"instance_profile", "default_chain"}:
        # Use the provider/role integration supported by the cluster's
        # Hadoop AWS module and AWS SDK version. On EMR, prefer the
        # instance profile/role configured for the cluster.
        pass
    else:
        raise ValueError(f"Unsupported S3 authentication mode: {auth}")

    builder = (
        builder.config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "200")
        .config(H + "fs.s3a.fast.upload", "true")
    )

    return builder.getOrCreate()
```

### src/etl/io.py

```python
from pyspark.sql import DataFrame, SparkSession


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("parquet").load(path)


def write_parquet(
    df: DataFrame,
    path: str,
    *,
    compression: str = "snappy",
    partition_by: list[str] | None = None,
    mode: str = "overwrite",
) -> None:
    writer = (
        df.write.format("parquet")
        .option("compression", compression)
        .mode(mode)
    )

    if partition_by:
        writer = writer.option(
            "partitionOverwriteMode", "dynamic"
        ).partitionBy(*partition_by)

    writer.save(path)
```

### src/etl/transforms.py

Pure transformation functions: no SparkSession creation and no I/O.

```python
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_sales(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("year", F.year("sale_date"))
        .withColumn("month", F.month("sale_date"))
        .withColumn("amount", F.col("amount").cast("double"))
        .filter(F.col("amount").isNotNull())
    )
```

### src/etl/jobs/daily_sales.py

```python
from __future__ import annotations

import argparse

from etl.config import load_config
from etl.io import read_parquet, write_parquet
from etl.session import build_spark
from etl.transforms import transform_sales


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default=None, help="dev or prod")
    args = parser.parse_args()

    cfg = load_config(args.env)
    spark = build_spark(
        cfg["spark"]["app_name"],
        master=cfg["spark"].get("master"),
        auth=cfg["spark"]["auth"],
        s3_endpoint=cfg["spark"].get("s3_endpoint"),
    )

    try:
        source = read_parquet(spark, cfg["paths"]["input"])
        result = transform_sales(source)
        write_parquet(
            result,
            cfg["paths"]["output"],
            compression=cfg["write"]["compression"],
            partition_by=cfg["write"].get("partition_by"),
            mode=cfg["write"]["mode"],
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
```

## 5. Tests

### tests/conftest.py

```python
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("etl-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()
```

### tests/test_transforms.py

```python
from datetime import date

from etl.transforms import transform_sales


def test_adds_partition_columns(spark):
    df = spark.createDataFrame(
        [(date(2024, 1, 15), "10.5")],
        ["sale_date", "amount"],
    )

    row = transform_sales(df).collect()[0]
    assert row["year"] == 2024
    assert row["month"] == 1
    assert row["amount"] == 10.5
```

Run locally:

```bash
pip install -e ".[dev]"
pytest -q
```

## 6. Submission

### scripts/submit.sh

```bash
#!/usr/bin/env bash
set -euo pipefail

ENV="${1:-prod}"

spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "daily-sales-${ENV}" \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=s3.us-east-1.amazonaws.com \
  --conf spark.hadoop.fs.s3a.fast.upload=true \
  --conf spark.sql.sources.partitionOverwriteMode=dynamic \
  --conf spark.sql.shuffle.partitions=400 \
  --py-files dist/etl.zip \
  src/etl/jobs/daily_sales.py --env "${ENV}"
```

Build/package the application before submission and ensure the archive or wheel is available to the cluster. The `--packages` coordinates above are examples only: align them with the cluster's Hadoop and AWS SDK versions.

Local run:

```bash
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
ETL_ENV=dev python -m etl.jobs.daily_sales --env dev
```

Cluster run:

```bash
bash scripts/submit.sh prod
```

On EMR or another AWS-hosted platform, grant the cluster/workload role the required S3 permissions. Avoid static keys in production.

## 7. Key design decisions

| Decision | Reason |
| --- | --- |
| Session created only in `session.py` | One place for Spark and S3 settings; avoids configuration drift. |
| Authentication selected by config | Same application can run locally and on a cluster. |
| IAM roles in production | Avoids long-lived credentials in code and deployment config. |
| Dynamic partition overwrite | Limits overwrite to partitions represented in the write DataFrame when supported by the file source and table layout. Validate behavior for the target storage/catalog. |
| Pure transformation functions | Easier unit testing and reuse. |
| YAML configuration | Separates environment-specific paths and settings from code. |
| Explicit connector compatibility | S3A dependencies must match the Hadoop version bundled with Spark. |

This is a starter skeleton. Replace the sample sales transformation and job with domain-specific logic while keeping the configuration, session, I/O, and testing boundaries.
