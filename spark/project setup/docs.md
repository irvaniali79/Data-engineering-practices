# Complete Summary of the Chat

## 1. Compression: Snappy in Spark

- **Snappy** is a fast compression codec, chosen for **low-latency** workloads (interactive queries, real-time pipelines, shuffle).
- Configure internal compression: `spark.io.compression.codec=snappy`.
- **Parquet**: Snappy is the common default; for partitioned tables set via table property `parquet.compression`.
- Trade-off: **fast but worse ratio** than Gzip; **Zstd** is a modern all-rounder alternative.
- Native-library loading errors (`UnsatisfiedLinkError`) are a known Snappy issue; workarounds: pure-Java implementation, custom temp dir, version compatibility.

## 2. `partitionBy` + `mode("overwrite")` on S3 — ⚠️ Data-Loss Risk

- Default behavior is **static overwrite mode**: Spark **deletes the entire target root path** before writing → **wipes unrelated partitions**.
- Fix: enable **dynamic partition overwrite**:
  ```python
  .option("partitionOverwriteMode", "dynamic")
  ```
  or set `spark.sql.sources.partitionOverwriteMode=dynamic`.
- Dynamic mode deletes **only partitions matching the DataFrame being written**.

## 3. `.parquet("s3://bucket/output/")`

- Syntactic sugar for `.format("parquet").save("s3://bucket/output/")`.
- The path is just the **destination URI** on S3.
- Alternatives:
  - `.format("parquet").save(path)` — most flexible
  - Other shortcuts: `.csv(...)`, `.json(...)`, `.orc(...)`
  - Table-based: `.saveAsTable(...)`, `df.writeTo(...)`

## 4. Save Modes

| Mode | Behavior |
| :--- | :--- |
| `error` / `errorifexists` | **Default** — fail if target exists |
| `append` | Add to existing data |
| `overwrite` | Replace existing data |
| `ignore` | Silently do nothing if target exists |

## 5. `.createOrReplace()`

- Part of **DataFrameWriterV2** API via `df.writeTo(tableName)`.
- Replaces **both data AND metadata** (schema, partitioning, properties).
- **Not equivalent** to V1 `.mode("overwrite")`, which may preserve or fail on schema changes.
- Targets a **catalog table**, not a raw S3 path.
- `.create()` forces a new session instead of reusing.

## 6. Reading a Path with Another Format

- You can use `.format("csv")`, `.format("json")`, `.format("orc")`, etc.
- **Format must match actual file contents**; Spark does not convert on read.
- To convert: read in native format → write out in target format.

## 7. Why Spark Doesn't Infer Format from Extensions

- Format is an **explicit data source property**, not a filename convention.
- Extensions are unreliable; Spark reads **directories**, not individual files; Spark-generated files may have arbitrary names.
- Auto-detection was proposed (SPARK-8000) but never implemented.
- **Compression** codecs (`.gz`) *can* be inferred — structural format cannot.

## 8. `getOrCreate()` & `SparkSession`

```python
spark = SparkSession.builder.appName("MyApp").getOrCreate()
```
- **Idempotent**: returns existing valid session, or creates a new one.
- `.appName()` is just a label for UI/Resource Manager; builder `.config(...)` options are **merged** into an existing session.
- Use `.create()` to force a new session.
- Does **not** start a cluster immediately — resources are allocated lazily on actions.

### What SparkSession Is & Why It Exists
- **Unified entry point** to Spark's DataFrame/Dataset API, introduced in **Spark 2.0**.
- Provides: DataFrame creation, SQL, catalog, config, streaming, and the underlying `SparkContext`.

### The "Fragmented Collection" Before Spark 2.0
Spark 1.x had separate context objects: `SparkContext`, `SQLContext`, `HiveContext`, `StreamingContext`.

**Where they were stored:** as ordinary Java/Scala object instances in the **driver JVM's memory**, referenced by local variables in your code. **No central registry**; each held **duplicated internal state** (own `SQLConf`, catalog, function registry), so UDFs/configs were invisible across contexts.

**How SparkSession fixed it:** one object internally owns a `SparkContext`, a `SessionState` (SQLConf, catalog, function registry, analyzer/optimizer), and a `SharedState`. Everything hangs off one entry point: `spark.sparkContext`, `spark.read`, `spark.sql`, `spark.streams`, `spark.conf`, `spark.catalog`.

## 9. How Spark Accesses S3

- Uses the **S3A connector** (`hadoop-aws`), the recommended replacement for older `s3://`/`s3n://`.
- **Credential provider chain** (prioritized): `TemporaryAWSCredentialsProvider` → `SimpleAWSCredentialsProvider` → `EnvironmentVariableCredentialsProvider` → `IAMInstanceCredentialsProvider`.
- **Instance profile (IAM role)** is the recommended prod method on EC2/EMR/Databricks.
- Configure via `spark.hadoop.fs.s3a.*` properties (through `spark-defaults.conf`, `spark.sparkContext.hadoopConfiguration`, or code).
- Common pitfalls: mismatched `hadoop-aws` version, missing endpoint/region, deprecated `s3://` scheme.

## 10. Discovering `.option()` Values

- **No programmatic API** to list valid options at runtime.
- Consult **official API documentation** (Databricks consolidated options tables) or **Spark source code** (`SQLConf.scala`, `ParquetFileFormat`).
- Parquet compression valid values: `none`, `uncompressed`, `snappy`, `gzip`, `lzo`, `brotli`, `lz4`, `lz4_raw`, `zstd` (default `snappy`).

## 11. Full PySpark Project Setup

```
pyspark-etl/
├── conf/{dev,prod}.yaml
├── src/etl/{config,session,io,transforms}.py
│   └── jobs/daily_sales.py
├── tests/{conftest,test_transforms}.py
└── scripts/submit.sh
```

**Design rules:**
- `session.py` owns Spark + S3 auth (only place a session is created).
- `transforms.py` is **pure** (no I/O, no SparkSession) → easy to unit-test.
- `jobs/*.py` orchestrates read → transform → write → stop.
- Config in YAML, selected by `ETL_ENV`.

## 12. `.master("local[2]")`

- Tells Spark **where to run** and **how much parallelism**: local mode, **2 worker threads**.
- `local` = 1 thread, `local[*]` = all cores.
- Driver and executors run in the **same JVM**; no cluster manager.
- Fixed, minimal, reproducible parallelism → ideal for **tests and local dev**.
- Must be set **before** session creation; **not for production**.

## 13. `transform_sales` Explained

```python
def transform_sales(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("year",  F.year("sale_date"))
          .withColumn("month", F.month("sale_date"))
          .withColumn("amount", F.col("amount").cast("double"))
          .filter(F.col("amount").isNotNull())
    )
```

- **`withColumn("year", F.year("sale_date"))`** — appends a `year` column extracted from `sale_date`.
- **`withColumn("month", F.month("sale_date"))`** — appends month number (1–12).
- **`withColumn("amount", F.col("amount").cast("double"))`** — replaces `amount` in place, retyped to `double` (invalid strings become `null` in Spark 3.x).
- **`.filter(F.col("amount").isNotNull())`** — drops rows where `amount` is null (including failed casts).

**Key semantics:**
- **Lazy** — builds a logical plan; nothing runs until an action.
- **Immutable** — returns a new DataFrame; `df` unchanged.
- **Pure function** — no SparkSession, no I/O → testable and reusable.

## 14. `spark.stop()`

- **Graceful shutdown** of the underlying `SparkContext`: releases executors, closes cluster connection, stops Web UI, stops background threads.
- Session becomes **dead** — further operations fail.
- **Why call it:** resource leaks in containers/shared environments; multiple sessions in tests; shared cluster etiquette; clean restart.
- **Best practice:** wrap in `try/finally` (or use a context manager) so the session stops even on error.
- Trivial scripts may survive without it, but **production/tests/long-running services should always call it**.

## 15. `spark-submit`

- The **official launcher** in Spark's `bin/` — the bridge between your code and the cluster manager.
- Sets up classpath, negotiates with YARN/K8s/standalone uniformly, launches the application in `client` or `cluster` deploy mode.
- **Key options:** `--master`, `--deploy-mode`, `--class`, `--conf`, `--py-files`, `--jars`, `--packages`.
- **Deploy modes:** `client` (driver on submitting machine) vs `cluster` (driver inside cluster — standard for production).

## 16. The Full `spark-submit` Command Explained

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "daily-sales-${ENV}" \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=s3.us-east-1.amazonaws.com \
  --conf spark.hadoop.fs.s3a.fast.upload=true \
  --conf spark.sql.sources.partitionOverwriteMode=dynamic \
  --conf spark.sql.shuffle.partitions=400 \
  src/etl/jobs/daily_sales.py --env "${ENV}"
```

| Parameter | What it does |
| :--- | :--- |
| `--master yarn` | Use YARN as cluster manager |
| `--deploy-mode cluster` | Driver runs inside the cluster (production standard) |
| `--name "daily-sales-${ENV}"` | Application label in YARN/Spark UI (shell-expanded) |
| `--packages ...hadoop-aws..., ...aws-java-sdk-bundle...` | Fetches S3A connector + AWS SDK from Maven |
| `--conf spark.hadoop.fs.s3a.endpoint=...` | Pins S3 region endpoint (avoids 403/301 errors) |
| `--conf spark.hadoop.fs.s3a.fast.upload=true` | Streams S3 uploads instead of buffering whole files |
| `--conf spark.sql.sources.partitionOverwriteMode=dynamic` | **Safe overwrite** — only touches partitions in the DataFrame |
| `--conf spark.sql.shuffle.partitions=400` | Default shuffle partition count (raised from 200) |
| `src/etl/jobs/daily_sales.py` | Main Python application file |
| `--env "${ENV}"` | **Application argument** (passed to `argparse`), selects the YAML config |

**Flow:** spark-submit resolves packages → YARN allocates driver container → `daily_sales.py` loads config → `build_spark()` creates session with S3A config → reads `s3a://.../raw/`, transforms, writes with dynamic overwrite to `s3a://.../curated/` → `spark.stop()`.

---

## 🔑 Key Takeaways (One-Liners)

1. **Overwrite + partitionBy on S3** → always use `partitionOverwriteMode=dynamic` to avoid wiping unrelated data.
2. `.parquet(path)` = shorthand for `.format("parquet").save(path)`.
3. Default save mode is **`error`** (fail on existing) — choose deliberately.
4. `.createOrReplace()` is V2 table API — replaces **metadata too**.
5. Always specify the **correct format on read**; Spark does not guess from extensions.
6. `getOrCreate()` is the **safe, idempotent** way to get a `SparkSession`.
7. `SparkSession` replaced the **fragmented pre-2.0 context objects** with a single unified entry point.
8. S3 access uses the **S3A connector** + **credential provider chain**; prefer **IAM instance profiles** in production.
9. `local[2]` = local mode, 2 threads — for **dev and tests only**.
10. `transforms.py` should be **pure** (no I/O, no session) — testable, reusable.
11. Always call **`spark.stop()`** in a `try/finally`.
12. `spark-submit` is the **cluster launcher**; its flags configure target, auth, dependencies, and tuning — arguments after the script go to your application.