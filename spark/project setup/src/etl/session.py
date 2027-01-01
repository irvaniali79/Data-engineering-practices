from __future__ import annotations

import os

from pyspark.sql import SparkSession

HADOOP_PREFIX = "spark.hadoop."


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
        HADOOP_PREFIX + "fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    )

    if s3_endpoint:
        builder = builder.config(HADOOP_PREFIX + "fs.s3a.endpoint", s3_endpoint)

    if auth == "static":
        # Local development only. Never commit or log credentials.
        builder = (
            builder.config(
                HADOOP_PREFIX + "fs.s3a.access.key",
                os.environ["AWS_ACCESS_KEY_ID"],
            )
            .config(
                HADOOP_PREFIX + "fs.s3a.secret.key",
                os.environ["AWS_SECRET_ACCESS_KEY"],
            )
            .config(
                HADOOP_PREFIX + "fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )
    elif auth == "env":
        builder = builder.config(
            HADOOP_PREFIX + "fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        )
    elif auth == "default_chain":
        # Use the credential-provider chain supported by the Hadoop AWS
        # module bundled with your Spark distribution. On AWS clusters,
        # prefer the platform's IAM role / workload identity integration.
        pass
    else:
        raise ValueError(f"Unsupported S3 auth mode: {auth}")

    return (
        builder.config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "200")
        .config(HADOOP_PREFIX + "fs.s3a.fast.upload", "true")
        .getOrCreate()
    )
