# PySpark ETL project setup

## Layout

- `conf/`: environment-specific YAML configuration.
- `src/etl/session.py`: the only application module that creates SparkSession and configures S3A.
- `src/etl/io.py`: Parquet read/write helpers.
- `src/etl/transforms.py`: pure DataFrame transformations.
- `src/etl/jobs/`: executable job orchestration.
- `tests/`: local Spark tests.
- `scripts/submit.sh`: cluster submission example.

## Local setup

Requires Python 3.10+ and a compatible Java runtime for the selected PySpark release.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest -q
```

Run the sample job:

```bash
ETL_ENV=dev python -m etl.jobs.daily_sales --env dev
```

## S3 authentication and deployment

For local development, configure environment credentials or another supported AWS credential chain. Never commit access keys. In production, prefer an IAM role or workload identity with least-privilege S3 permissions.

The S3A connector (`hadoop-aws`) and AWS SDK dependencies must match the Hadoop version bundled with the target Spark distribution. Add compatible dependencies to the cluster or `spark-submit --packages` only after checking that compatibility. The credential-provider class also differs between Hadoop/AWS SDK generations; configure the provider supported by that distribution.

The submission script is a YARN example. Adjust the master, deploy mode, packaging, and cluster-specific settings for EMR, Kubernetes, or your managed Spark platform.

## Safe writes

The session enables dynamic partition overwrite. Validate the semantics for your Spark version, file source, and catalog before using overwrite in production. Restrict output paths and IAM permissions to the intended dataset.
