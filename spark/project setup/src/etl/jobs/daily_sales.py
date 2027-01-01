from __future__ import annotations

import argparse

from etl.config import load_config
from etl.io import read_parquet, write_parquet
from etl.session import build_spark
from etl.transforms import transform_sales


def main() -> None:
    parser = argparse.ArgumentParser(description="Daily sales ETL")
    parser.add_argument("--env", choices=("dev", "prod"), default=None)
    args = parser.parse_args()

    config = load_config(args.env)
    spark = build_spark(
        config["spark"]["app_name"],
        master=config["spark"].get("master"),
        auth=config["spark"].get("auth", "default_chain"),
        s3_endpoint=config["spark"].get("s3_endpoint"),
    )

    try:
        source = read_parquet(spark, config["paths"]["input"])
        transformed = transform_sales(source)
        write_parquet(
            transformed,
            config["paths"]["output"],
            compression=config["write"].get("compression", "snappy"),
            partition_by=config["write"].get("partition_by"),
            mode=config["write"].get("mode", "overwrite"),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
