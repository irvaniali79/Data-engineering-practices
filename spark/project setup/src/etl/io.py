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
        writer = (
            writer.option("partitionOverwriteMode", "dynamic")
            .partitionBy(*partition_by)
        )
    writer.save(path)
