from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_sales(df: DataFrame) -> DataFrame:
    """Apply business rules to sales data without performing I/O."""
    return (
        df.withColumn("year", F.year("sale_date"))
        .withColumn("month", F.month("sale_date"))
        .withColumn("amount", F.col("amount").cast("double"))
        .filter(F.col("amount").isNotNull())
    )
