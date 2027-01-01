from datetime import date

from etl.transforms import transform_sales


def test_adds_partition_columns_and_casts_amount(spark):
    frame = spark.createDataFrame(
        [(date(2024, 1, 15), "10.5"), (date(2024, 2, 2), "bad")],
        ["sale_date", "amount"],
    )

    rows = transform_sales(frame).orderBy("month").collect()

    assert len(rows) == 1
    assert rows[0]["year"] == 2024
    assert rows[0]["month"] == 1
    assert rows[0]["amount"] == 10.5
