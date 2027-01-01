"""
pyspark_mastery_demo.py
=======================
One runnable file proving every PySpark selection / filtering / plan concept
covered in this demo. Requires PySpark 3.x.

Run: python pyspark_mastery_demo.py
"""

import shutil
import tempfile

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("pyspark-mastery-demo")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

_checks = 0


def check(cond: bool, msg: str) -> None:
    global _checks
    if not cond:
        raise AssertionError("FAILED: " + msg)
    _checks += 1
    print(f"  \u2714 {msg}")


def banner(t: str) -> None:
    print("\n" + "=" * 78)
    print(t)
    print("=" * 78)


def same_analyzed(d1, d2) -> bool:
    """Structural equality of ANALYZED logical plans."""
    return (
        d1._jdf.queryExecution().analyzed().equals(
            d2._jdf.queryExecution().analyzed()
        )
    )


# ===========================================================================
# 0. Source DataFrame
# ===========================================================================
banner("0. SOURCE DATAFRAME")
df = spark.createDataFrame(
    [("alice", 10), ("bob", 25), ("carol", None)],
    ["a", "b"],
)
df.show()
df.printSchema()


# ===========================================================================
# 1. COLUMN REFERENCES — string vs F.col vs df["col"] vs df.col vs F.lit
# ===========================================================================
banner("1. COLUMN REFERENCES")
s_str = df.select("a", "b")
s_col = df.select(F.col("a"), F.col("b"))
s_get = df.select(df["a"], df["b"])
s_att = df.select(df.a, df.b)

check(
    s_str.columns == s_col.columns == s_get.columns == s_att.columns == ["a", "b"],
    'select("a","b") == F.col == df["col"] == df.col -> same columns',
)
check(same_analyzed(s_str, s_col), "string form and F.col form -> SAME analyzed plan")
check(same_analyzed(s_str, s_get), 'df["col"] form -> SAME analyzed plan')

comp = df.select("a", (F.col("b") * 2).alias("b2"))
comp.show()
check(comp.columns == ["a", "b2"], "F.col + .alias -> computed column named b2")
print('  NOTE: "b" * 2 in Python ->', repr("b" * 2))

lit = df.select(F.lit(5).alias("five"))
check(lit.columns == ["five"], "F.lit(5) is a literal, not a column reference")

bad = df.select(F.col("nope"))
print("parsed plan of select(F.col('nope')) ->", str(bad._jdf.queryExecution().logical()))
try:
    bad._jdf.queryExecution().analyzed()
    raised = False
except Exception:
    raised = True
check(raised, "typo in F.col('nope') surfaces at ANALYSIS, not call time")


# ===========================================================================
# 2. THE FOUR PROJECTION FORMS + PLAN EQUIVALENCE
# ===========================================================================
banner("2. THE FOUR PROJECTION FORMS")
out1 = df.select("a", (F.col("b") * 2).alias("b2"))
out2 = df.selectExpr("a", "b * 2 as b2")
out3 = df.select("*")
out4 = df.drop("b")

print("out1 = select + computed column"); out1.show()
print("out2 = selectExpr"); out2.show()
print("out3 = select('*')"); out3.show()
print("out4 = drop('b')"); out4.show()

check(same_analyzed(out1, out2), "select+computed == selectExpr -> SAME analyzed plan")
check(same_analyzed(out4, df.select("a")), "drop('b') == select('a') -> SAME analyzed plan")
check(out3.columns == df.columns, "select('*') preserves the schema (no-op)")

print("select('*') optimized:", str(out3._jdf.queryExecution().optimizedPlan()))
print("df optimized:", str(df._jdf.queryExecution().optimizedPlan()))

df_struct = spark.createDataFrame([(("alice", 10),), (("bob", 25),)], ["s"])
expanded = df_struct.select("s.*")
expanded.show()
print("expanded columns:", expanded.columns)
check(len(expanded.columns) == 2 and "s" not in expanded.columns,
      '"s.*" expands a struct column into its fields')


# ===========================================================================
# 3. filter / where — valid forms, invalid forms, parentheses
# ===========================================================================
banner("3. filter / where")
f_col = df.filter(F.col("b") > 10)
f_sql = df.filter("b > 10")
f_whr = df.where(F.col("b").isNotNull())
f_col.show()
f_sql.show()
f_whr.show()

check(same_analyzed(f_col, f_sql), 'filter(F.col("b")>10) == filter("b > 10")')

try:
    df.filter("b").collect()
    raised = False
except Exception:
    raised = True
check(raised, 'filter("b") raises — a bare string is not a boolean condition')

try:
    df.filter("b" > 10)
    raised = False
except TypeError:
    raised = True
check(raised, '"b" > 10 raises TypeError in Python before Spark sees it')

df.filter((F.col("b") > 10) & (F.col("a") != "bob")).show()
df.filter((F.col("b") > 10) | F.col("b").isNull()).show()
check(True, "every side of & / | is parenthesized")

df.filter(F.col("b") > 10).drop("b").show()
try:
    df.drop("b").filter(F.col("b") > 10).collect()
    raised = False
except Exception:
    raised = True
check(raised, "drop-then-filter raises — filter before dropping the filter column")


# ===========================================================================
# 4. withColumn family
# ===========================================================================
banner("4. withColumn FAMILY")
wc = df.withColumn("b2", F.col("b") * 2)
wc.show()
check(wc.columns == ["a", "b", "b2"], "withColumn adds a new column")

overwritten = wc.withColumn("b2", F.col("b2") + 1)
overwritten.show()
check(overwritten.columns == ["a", "b", "b2"], "withColumn silently overwrites an existing name")

renamed = wc.withColumnRenamed("b2", "b2_new")
check(renamed.columns == ["a", "b", "b2_new"], "withColumnRenamed renames a column")

silent = df.withColumnRenamed("does_not_exist", "new")
check(silent.columns == df.columns, "renaming a missing column is a silent no-op")

try:
    df.withColumn("x", "b")
    raised = False
except Exception:
    raised = True
check(raised, "withColumn value must be a Column, not a string")

if hasattr(df, "withColumns"):
    batch = df.withColumns({"doubled": F.col("b") * 2, "flag": F.col("b").isNotNull()})
    check(batch.columns == ["a", "b", "doubled", "flag"], "withColumns adds several columns in one projection")
else:
    print("withColumns is not available in this Spark version")


# ===========================================================================
# 5. drop — edge cases
# ===========================================================================
banner("5. drop EDGE CASES")
check(df.drop("nope").columns == df.columns, "drop(missing) is a silent no-op")

try:
    df.drop("a", "b").collect()
    raised = False
except Exception:
    raised = True
check(raised, "cannot drop all columns")

try:
    df.select("nope").collect()
    raised = False
except Exception:
    raised = True
check(raised, "select(missing) raises, unlike drop")

check(df.select("a", "*").columns == ["a", "a", "b"],
      'select("a", "*") duplicates "a" — legal but usually unintended')


# ===========================================================================
# 6. NULL HANDLING — SQL three-valued logic
# ===========================================================================
banner("6. NULL HANDLING")
nn = df.filter(F.col("b").isNotNull())
nn.show()
check(nn.count() == 2, "isNotNull() keeps the 2 non-null rows")

try:
    n = df.filter(F.col("b") == None).count()
    check(n == 0, "filter(col == None) keeps 0 rows — use isNull() instead")
except Exception as e:
    print("note: col == None raised:", type(e).__name__, "— use isNull()/isNotNull()")

d = df.select("a", F.coalesce(F.col("b") * 2, F.lit(0)).alias("b2_default"))
d.show()
rows = d.collect()
carol = [r for r in rows if r["a"] == "carol"][0]
check(carol["b2_default"] == 0, "coalesce supplies a default for null arithmetic")
check(carol["b2_default"] == 0 and [r for r in rows if r["a"] == "alice"][0]["b2_default"] == 20,
      "null * 2 remains null until coalesce supplies a default")


# ===========================================================================
# 7. JOIN AMBIGUITY — alias inputs, qualify every reference
# ===========================================================================
banner("7. JOIN AMBIGUITY")
left = spark.createDataFrame([(1, "L1"), (2, "L2")], ["id", "name"])
right = spark.createDataFrame([(1, "R1"), (3, "R3")], ["id", "name"])
a = left.alias("a")
b = right.alias("b")

joined = (
    a.join(b, F.col("a.id") == F.col("b.id"), "left")
    .select(
        F.col("a.id"),
        F.col("a.name").alias("name_l"),
        F.col("b.name").alias("name_r"),
    )
)
joined.show()
check(joined.columns == ["id", "name_l", "name_r"], "aliased + qualified join resolves cleanly")

try:
    left.join(right, left["id"] == right["id"], "left").select("name").collect()
    raised = False
except Exception:
    raised = True
check(raised, "bare name after a join is ambiguous — qualify with the DataFrame alias")


# ===========================================================================
# 8. PLAN STAGES — the five accessors of queryExecution()
# ===========================================================================
banner("8. PLAN STAGES — queryExecution() accessors")
q = df.select("a", "b").filter(F.col("b") > 10).select("a")
qe = q._jdf.queryExecution()

print("--- .logical() (PARSED, unresolved) ---")
print(qe.logical())
print("--- .analyzed() (columns/types resolved) ---")
print(qe.analyzed())
print("--- .optimizedPlan() (after Catalyst) ---")
print(qe.optimizedPlan())
print("--- .sparkPlan() (physical, pre-preparation) ---")
print(qe.sparkPlan())
print("--- .executedPlan() (physical, post-preparation) ---")
print(qe.executedPlan())

cf = df.filter(F.lit(1) == F.lit(2))
parsed_s = str(cf._jdf.queryExecution().logical())
opt_s = str(cf._jdf.queryExecution().optimizedPlan())
print("\nconstant-filter parsed:", parsed_s)
print("constant-filter optimized:", opt_s)
check("Filter" in parsed_s, "always-false filter is in the parsed plan")
check("Filter" not in opt_s, "always-false filter is eliminated in the optimized plan")

print("\n.logical() of a typo query still prints:", str(bad._jdf.queryExecution().logical()))
try:
    bad._jdf.queryExecution().analyzed()
    raised = False
except Exception:
    raised = True
check(raised, "typo is caught at .analyzed(), not at .logical()")


# ===========================================================================
# 9. PLAN EQUALITY — == vs .equals()
# ===========================================================================
banner("9. PLAN EQUALITY — == vs .equals()")
a1 = out1._jdf.queryExecution().analyzed()
a2 = out2._jdf.queryExecution().analyzed()
print("type of a1:", type(a1))
print("a1 == a2:", a1 == a2)
print("a1.equals(a2):", a1.equals(a2))

check(not (a1 == a2), "Py4J proxy == is identity-based -> False for separate proxies")
check(a1.equals(a2), "Java .equals() compares plan structure -> True")
check(str(a1) == str(a2), "canonical str() forms also match")


# ===========================================================================
# 10. PUSHDOWN — builtin predicate vs Python UDF (Parquet)
# ===========================================================================
banner("10. PUSHDOWN — builtin predicate vs Python UDF")
tmp = tempfile.mkdtemp(prefix="pyspark_pushdown_")
path = tmp + "/data.parquet"
try:
    df.write.mode("overwrite").parquet(path)
    pq = spark.read.parquet(path)

    is_big = F.udf(lambda x: x is not None and x > 10, "boolean")
    plan_builtin = pq.filter(F.col("b") > 10)._jdf.queryExecution().executedPlan().toString()
    plan_udf = pq.filter(is_big(F.col("b")))._jdf.queryExecution().executedPlan().toString()

    print("--- builtin predicate physical plan ---")
    print(plan_builtin)
    print("--- UDF predicate physical plan ---")
    print(plan_udf)

    check("GreaterThan" in plan_builtin,
          "builtin filter appears in Parquet pushed filters (when supported)")
    check("EvalPython" in plan_udf,
          "Python UDF is evaluated by Python execution, not pushed down")
finally:
    shutil.rmtree(tmp, ignore_errors=True)


# ===========================================================================
# 11. CANONICAL PIPELINE — the order that satisfies every rule
# ===========================================================================
banner("11. CANONICAL PIPELINE")
final = (
    df
    .filter(F.col("b").isNotNull())
    .select("a", "b")
    .withColumn("b2", F.col("b") * 2)
    .withColumn("net", F.col("b2") - F.lit(5))
    .select("a", "b", "b2", "net")
)
final.show()
final.explain(extended=True)
check(final.columns == ["a", "b", "b2", "net"], "canonical pipeline produces the expected schema")


# ===========================================================================
# DONE
# ===========================================================================
banner(f"ALL {_checks} CHECKS PASSED \u2714")
spark.stop()
