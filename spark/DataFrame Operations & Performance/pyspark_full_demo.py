"""
pyspark_full_demo.py
====================
Topic: PySpark DataFrame Operations & Performance
Covers: describe/summary · F functions · join types · broadcast join ·
        set operations · null handling · shuffle · partitions · AQE
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 0. SETUP
spark = (
    SparkSession.builder
    .appName("PySpark_Full_Demo")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

orders = spark.createDataFrame(
    [
        (1, 100, "US", "2024-01-05", 250.0, "alice@x.com", "555-1111", None),
        (2, 101, "US", "2024-01-06", 300.0, "", "555-2222", None),
        (3, 102, "DE", "2024-02-10", 150.0, "carol@x.com", None, None),
        (4, 103, "IR", "2024-02-15", 500.0, None, None, None),
        (5, 100, "US", "2024-03-01", 700.0, "alice@x.com", "555-1111", None),
        (6, 104, "JP", "2024-03-07", None, "eve@x.com", "555-5555", None),
    ],
    ["order_id", "customer_id", "country", "order_date", "amount", "email", "phone", "backup_phone"],
)
customers = spark.createDataFrame(
    [(100, "Alice", "US"), (101, "Bob", "US"), (102, "Carol", "DE"),
     (104, "Dave", "JP"), (105, "Eve", "FR")],
    ["customer_id", "name", "country"],
)
countries = spark.createDataFrame(
    [("US", "United States"), ("DE", "Germany"), ("IR", "Iran"),
     ("JP", "Japan"), ("FR", "France")],
    ["country", "country_name"],
)

print("=" * 70, "\nSECTION 0 — INPUT DATA\n", "=" * 70)
orders.show()
customers.show()

# 1. describe() vs summary()
print("\nSECTION 1 — describe() vs summary()")
orders.describe("amount").show()
orders.summary("amount").show()
orders.summary("amount", "10%", "90%").show()

# 2. Useful F functions
print("\nSECTION 2 — F functions")
orders.groupBy("country").agg(
    F.sum("amount").alias("total"),
    F.count("*").alias("row_count"),
    F.count("amount").alias("non_null_amounts"),
    F.countDistinct("customer_id").alias("uniq_customers"),
    F.avg("amount").alias("avg_amt"),
    F.min("amount").alias("min_amt"),
    F.max("amount").alias("max_amt"),
    F.stddev("amount").alias("std_amt"),
    F.percentile_approx("amount", 0.5).alias("median"),
    F.collect_set("customer_id").alias("customer_ids"),
).show(truncate=False)

orders.select(
    "order_id",
    F.lower("email").alias("email_lower"),
    F.trim("email").alias("email_trimmed"),
    F.substring("country", 1, 1).alias("country_initial"),
    F.concat_ws("-", "country", "order_id").alias("composite_key"),
    F.regexp_extract("email", r"^([^@]+)", 1).alias("email_user"),
).show(truncate=False)

orders.select(
    "order_id", "order_date", F.to_date("order_date").alias("parsed_date"),
    F.year("order_date").alias("year"), F.month("order_date").alias("month"),
    F.date_add("order_date", 7).alias("plus_7_days"),
    F.date_format("order_date", "yyyy/MM").alias("year_month"),
).show()

orders.select(
    "order_id", "amount",
    F.when(F.col("amount") > 400, "high")
     .when(F.col("amount") > 200, "medium").otherwise("low").alias("amount_tier"),
    F.round(F.col("amount") * 1.1, 2).alias("with_tax"),
    F.greatest(F.col("amount"), F.lit(100)).alias("at_least_100"),
).show()

w = Window.partitionBy("customer_id").orderBy("order_date")
orders.withColumn("running_total", F.sum("amount").over(w)) \
      .withColumn("row_num", F.row_number().over(w)) \
      .withColumn("prev_amount", F.lag("amount").over(w)) \
      .select("customer_id", "order_id", "order_date", "amount",
              "running_total", "row_num", "prev_amount").show(truncate=False)

# 3. Join types
print("\nSECTION 3 — Join types")
for how in ["inner", "left", "right", "full", "left_semi", "left_anti"]:
    print(f"\\n[how={how!r}]")
    result = orders.join(customers, on="customer_id", how=how)
    print(f"row count={result.count()}, columns={result.columns}")
    result.select("customer_id", "order_id", "name").show()

orders.select("order_id").crossJoin(countries.select("country")).show(5)

# 4. Broadcast joins
print("\nSECTION 4 — Broadcast join")
df_b1 = orders.join(F.broadcast(countries), on="country")
df_b1.explain()
df_b1.show()
df_b2 = orders.join(countries.hint("broadcast"), on="country")
df_b2.explain()

orders.createOrReplaceTempView("orders")
countries.createOrReplaceTempView("countries")
df_b3 = spark.sql("""
    SELECT /*+ BROADCAST(countries) */ o.order_id, o.country, c.country_name
    FROM orders o JOIN countries c ON o.country = c.country
""")
df_b3.explain()
df_b3.show()
hinted_countries = countries.hint("broadcast")
orders.join(hinted_countries, on="country").count()
orders.select("country").join(hinted_countries, on="country").count()
orders.join(countries, on="country").explain()

# 5. Set operations
print("\nSECTION 5 — Set operations")
a = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "val"])
b = spark.createDataFrame([(2, "y"), (3, "z")], ["id", "val"])
a.union(b).show()
a.unionByName(b).show()
c = spark.createDataFrame([(4, "w")], ["id", "val"])
d = spark.createDataFrame([(5,)], ["id"])
c.unionByName(d, allowMissingColumns=True).show()
a.intersect(b).show()
a.subtract(b).show()
e = spark.createDataFrame([("x", 1)], ["val", "id"])
a.union(e).show()

# 6. Null handling
print("\nSECTION 6 — Null handling")
orders.select("order_id", "email", "phone", "backup_phone", "amount").show()
orders.filter(F.col("email").isNull()).show()
orders.filter(F.col("email").isNotNull()).show()
orders.na.drop(subset=["email", "phone"]).show()
orders.na.fill({"amount": 0, "email": "N/A"}).show()
orders.na.replace([""], ["N/A"], "email").show()
orders.withColumn(
    "contact", F.coalesce(F.col("phone"), F.col("backup_phone"), F.lit("No phone"))
).select("order_id", "phone", "backup_phone", "contact").show()
orders.withColumn(
    "email_clean", F.nvl(F.col("email"), F.lit("Unknown"))
).select("order_id", "email", "email_clean").show()
orders.withColumn(
    "email_clean",
    F.when(F.col("email").isNull() | (F.col("email") == ""), F.lit("Unknown"))
     .otherwise(F.col("email")),
).select("order_id", "email", "email_clean").show()
orders.withColumn(
    "email_bucket",
    F.when(F.col("email").isNull(), F.lit("MISSING"))
     .when(F.col("email") == "", F.lit("EMPTY"))
     .when(F.col("email").contains("@"), F.lit("EMAIL"))
     .otherwise(F.lit("OTHER")),
).select("order_id", "email", "email_bucket").show()
orders.na.replace([""], [None], "email").withColumn(
    "email_clean", F.nvl(F.col("email"), F.lit("Unknown"))
).select("order_id", "email", "email_clean").show()

# 7. Shuffle — wide vs narrow
print("\nSECTION 7 — Shuffle: wide vs narrow")
orders.filter(F.col("amount") > 200).select("order_id", "amount").explain()
orders.groupBy("country").agg(F.sum("amount").alias("total")).explain()
orders.join(customers, on="customer_id").explain()
orders.union(orders).explain()
orders.select("country").intersect(customers.select("country")).explain()

# 8. Partition count and AQE
print("\nSECTION 8 — Partition count & AQE")
print("shuffle.partitions =", spark.conf.get("spark.sql.shuffle.partitions"))
print("adaptive.enabled =", spark.conf.get("spark.sql.adaptive.enabled"))
print("autoBroadcastJoinThreshold =", spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))
agg = orders.groupBy("country").agg(F.sum("amount").alias("total"))
agg.collect()
print("After AQE:", agg.rdd.getNumPartitions(), "partition(s)")
agg_forced = orders.repartition(4).groupBy("country").agg(F.sum("amount").alias("total"))
agg_forced.collect()
print("After repartition(4):", agg_forced.rdd.getNumPartitions(), "partition(s)")
agg.explain()
for key in [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.adaptive.coalescePartitions.minPartitionSize",
    "spark.sql.adaptive.skewJoin.enabled",
]:
    print(key, "=", spark.conf.get(key))

# 9. AQE — skew and coalesce
print("\nSECTION 9 — AQE: coalesce + skew")
skewed = (
    spark.range(10_000).withColumn("key", F.lit("hot"))
    .union(spark.range(10).withColumn("key", F.lit("cold")))
    .withColumn("amount", F.lit(1))
)
result = skewed.groupBy("key").agg(F.sum("amount").alias("total"))
result.explain()
result.show()

print("\nDONE — all sections executed successfully")
spark.stop()
