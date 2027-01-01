# Complete Summary — PySpark Selection, Filtering & Plan Stages

## 1. The central theme

**Column references in PySpark** — what `F.col()` is, how it differs from a plain string, how `select` vs `filter` accept them — plus **plan-stage reasoning** and **correct plan comparison**.

---

## 2. Column references — all forms

| Form | Type | Works where | Use for |
| :--- | :--- | :--- | :--- |
| `"col"` | `str` | String-accepting APIs (`select`, `groupBy`, `orderBy`, `drop`, `agg(F.sum("x"))`, SQL strings in `filter`) | simple column lists |
| `F.col("col")` | `Column` | **anywhere** a `Column` is expected | composition: arithmetic, casts, comparisons, aliases, null checks |
| `df["col"]` | `Column` bound to `df` | anywhere; **disambiguates after joins** | post-join references |
| `df.col` | same as `df["col"]` | — | **avoid** — clashes with DataFrame methods |
| `F.lit(v)` | `Column` (constant) | anywhere | fixed value on every row |

**Key facts**
- `F.col("x")` is a **lazy expression node** — no data read, no computation. Resolved at **analysis**, so a typo raises `AnalysisException` when the plan is built, **not** at `F.col(...)` call time.
- Inside `select`, `"col"` and `F.col("col")` produce the **same plan** — zero performance difference.
- `"col" * 2` is Python **string repetition** → `"colcol"`, not arithmetic. Composition **requires** `F.col`.
- After a join, neither bare string nor `F.col("col")` disambiguates — use `df_a["col"]` or `F.col("a.col")`.

---

## 3. `F.lit(v)` — the constant column

- Turns a **Python constant** into a `Column` so it can participate in column expressions (`Literal(v)` node in the plan).
- **Required** wherever a constant meets a column operator: `F.col("b2") - F.lit(5)`, `F.coalesce(..., F.lit(0))`, `F.when(cond, F.lit("high"))`, constant columns `F.lit("batch")`.
- **Auto-wrapped** for bare comparisons: `F.col("b") > 10` works without `lit`.
- Type is inferred from the Python value; cast when needed — `F.lit(None)` has `NullType`, so use `F.lit(None).cast("string")`.
- **Not** for null tests: `col == F.lit(None)` keeps 0 rows — use `.isNull()`.

| | `F.col("b")` | `F.lit(5)` |
| :--- | :--- | :--- |
| Value | varies per row (reads column `b`) | same on every row |
| Plan node | `Attribute` | `Literal` |

---

## 4. The five operations

| Operation | Purpose | Returns | Notes |
| :--- | :--- | :--- | :--- |
| `select(...)` | **Projection** — choose columns | same rows, fewer/computed columns | accepts `str`, `Column`, list of either |
| `filter(...)` / `where(...)` | **Predicate** — choose rows | same columns, fewer rows | boolean `Column` **or** SQL expression string; `where` is an alias |
| `withColumn(name, col)` | Add/replace **one** column | keeps all existing columns | **must** be a `Column` — string → `AssertionError` |
| `withColumnRenamed(old, new)` | Rename one column | — | **silent no-op** if `old` missing |
| `drop("col")` | Remove columns | — | separate args; **silent** if missing; can't drop all |

**`select` vs `filter`** — different operations: `select` picks **columns**, `filter` picks **rows**. A bare string `"x"` is **not** a valid filter condition — you need `F.col("x") > 10` or `"x > 10"`.

---

## 5. The four projection forms

| Expression | Output | Same plan as |
| :--- | :--- | :--- |
| `df.select("a", (F.col("b")*2).alias("b2"))` | `a, b2` | `selectExpr` |
| `df.selectExpr("a", "b * 2 as b2")` | `a, b2` | `select` + `F.col` |
| `df.select("*")` | `a, b` | `df` (no-op) — real use: `"s.*"` expands a struct |
| `df.drop("b")` | `a` | `df.select("a")` |

**`selectExpr` rules**
- Takes **one SQL expression per argument** — `selectExpr("a", "b", "b * 2 as b2")` ✅; `selectExpr("a,b,b * 2 as b2")` ❌ `ParseException`.
- List form works: `selectExpr(["a", "b", "b * 2 as b2"])`.
- For a genuine comma-separated SQL projection, use `spark.sql("SELECT a, b, b*2 AS b2 FROM t")`.

---

## 6. `withColumn` vs `selectExpr` — the exact relationship

**For a new column**, Spark implements `withColumn` as `select("*", col.alias(name))`:

```python
df.withColumn("b2", F.col("b") * 2)
≡ df.select("*", (F.col("b") * 2).alias("b2"))
≡ df.selectExpr("*", "b * 2 as b2")
≡ df.select("a", "b", (F.col("b") * 2).alias("b2"))   # only if schema is exactly a, b
```

**Is `df.selectExpr("a", "b", "b * 2 as b2")` equal to `withColumn("b2", F.col("b") * 2)`?**
**Yes — but only when the frame has exactly columns `a, b` in that order.** They then have the same schema, same data, **same analyzed plan**.

**Where they diverge:**

| Scenario | `withColumn` | `selectExpr("a","b",...)` |
| :--- | :--- | :--- |
| Extra column `c` present | **kept** | **dropped** |
| Column order | appends at end | whatever you list |
| Overwrite an existing name | replaces **in place** | drops old, appends at end |
| Schema changes upstream | adapts | breaks / drops new columns |
| Special column names | `F.col("my col")` | needs backticks |

**Safe equivalents of `withColumn` for a new column:** `select("*", expr.alias(name))` or `selectExpr("*", "expr as name")` — these match regardless of the rest of the schema.

---

## 7. Null handling — SQL three-valued logic

- Comparison with `NULL` → `UNKNOWN`, not `TRUE`/`FALSE`. `filter` keeps only `TRUE` → **`col == None` drops everything** (0 rows). Use `isNull()` / `isNotNull()`.
- Nulls in predicates are **silently excluded** — add `| col.isNull()` if you need to keep them.
- **Null propagates through arithmetic**: `null * 2 = null`, `null - 5 = null`. Use `F.coalesce(expr, F.lit(default))`.
- "Any non-null" pattern: `F.coalesce(c1, c2, ...).isNotNull()` — extensible. Don't confuse `c1.isNotNull() & c2.isNotNull()` (requires **both**) with "either".

---

## 8. The plan stages (`queryExecution()`)

```
Your Python code
      │
      ▼
1. PARSED      .logical()         ← what you wrote; columns unresolved
      │  Analysis (catalog lookup, type check, source resolution)
      ▼
2. ANALYZED    .analyzed()        ← columns/types resolved  ← compare here for "same query?"
      │  Catalyst optimizer (pushdown, pruning, folding)
      ▼
3. OPTIMIZED   .optimizedPlan()   ← how to do it cheaply     ← inspect pushdown here
      │  Planning (physical operators)
      ▼
4. PHYSICAL    .sparkPlan()       ← operator tree
      │  Preparation (whole-stage codegen `*(n)`, EnsureRequirements)
      ▼
4b. EXECUTED   .executedPlan()    ← what actually runs
```

| Stage | What changed | Errors surface here |
| :--- | :--- | :--- |
| **Parsed** | — (your code) | `ParseException` (bad SQL string) |
| **Analyzed** | Columns resolved, types checked, sources bound | **`AnalysisException`** — typos, ambiguity, type mismatch |
| **Optimized** | Predicate pushdown, projection pruning, constant folding, join reorder | (rare) pushdown-past-projection edge case |
| **Physical** | Operators chosen (join strategy, scan type, exchanges) | (rare) |
| **Executed** | Codegen wrappers `*(n)`, inserted exchanges | runtime only |

- **See all stages:** `df.explain(extended=True)` or `df._jdf.queryExecution()`.
- **`.logical()` does NOT validate** — a typo query still prints a plan; `.analyzed()` raises.
- **Parsed ≠ optimized:** `df.filter(F.lit(1) == F.lit(2))` has `Filter` in the parsed plan, but it's **eliminated** in the optimized plan (constant folding).
- **Mental model:** *parsed = what you wrote; analyzed = what it means; optimized = how to do it cheaply; physical = how to run it.*

---

## 9. The Py4J proxy equality bug (critical)

```python
# ❌ BROKEN — compares Python proxy identity, always False
out1._jdf.queryExecution().logical() == out2._jdf.queryExecution().logical()
```

Each call returns a **fresh Py4J `JavaObject` proxy**; Python `==` compares `_java_object_id`, not Scala structural equality → always `False`.

```python
# ✅ CORRECT — Java .equals() (Scala case classes compare structurally)
out1._jdf.queryExecution().analyzed().equals(
    out2._jdf.queryExecution().analyzed()
)

# ✅ or canonical string forms
str(qe1.logical()) == str(qe2.logical())
```

**Which stage to compare:** `.analyzed()` answers "are these the same query?" — `select` vs `selectExpr`, `filter` vs `where` are **identical** at the analyzed stage. `.optimizedPlan()` answers "will this run the same/efficiently?".

**What the accessors return:** every hop is a Py4J `JavaObject`; `print()` calls the JVM `toString()`:

| Call | Prints |
| :--- | :--- |
| `out2._jdf` | `Dataset[a: string, b2: bigint]` |
| `queryExecution()` | all four plan sections |
| `.logical()` | just the parsed tree, e.g. `Project [a#12, (b#13 * 2) AS b2#14] +- LocalRelation [a#12, b#13]` |

Column IDs (`#12`) are per-session — never assert on them.

---

## 10. Best practices (consolidated)

**Column references**
- Strings in simple APIs (`select("a")`, `groupBy("a")`); `F.col()` in expressions; `df["col"]` after joins; never `df.col`.

**Projection**
- `select` = **explicit schema contract**; project **early** (column pruning pushed to source).
- Prefer `.alias()` in `select` over `withColumnRenamed` (which is silent on missing columns).
- No `select("*")` in production (except struct expansion).
- `selectExpr` for SQL one-liners — **one expression per argument**; `select` + `F.col` for composable logic.
- Always `.alias()` computed columns.

**Filtering**
- **Filter before you drop** the filter column, **before** joins, **before** aggregations.
- Parenthesize **every** side of `&` / `|` (`&` binds tighter than `>`).
- Never `== None` — use `isNull()` / `isNotNull()`.

**`withColumn`**
- 1–2 columns → `withColumn`; 10+ or a loop → **single `select`** with aliases; Spark 3.3+ `withColumns({...})`.
- Overwriting an existing column is **silent** and happens **in place**.

**Joins**
- **Alias both inputs before the join**; qualify **every** post-join reference (`F.col("a.id")`).
- Rename colliding columns pre-join if needed after.

**Performance**
- No **Python UDFs** in predicates — they block pushdown (`BatchEvalPython`, no `PushedFilters`). Use built-ins.
- `cache()` **only** a reused, costly intermediate.
- Verify with `df.explain(extended=True)`: `Filter` below `FileScan`, only projected columns scanned, no surprise `Exchange`.

**Style**
- Chain in one readable pipeline; group same-type ops in `select`.
- Name intermediate boolean conditions beyond ~3 sub-expressions.
- `drop` after joins (redundant keys); `select` otherwise.

---

## 11. Canonical pipeline + concrete I/O

```python
result = (
    df
    .filter(F.col("b").isNotNull())            # 1. reduce ROWS first
    .select("a", "b")                          # 2. explicit schema contract (prunes)
    .withColumn("b2", F.col("b") * 2)          # 3. local derived column
    .withColumn("net", F.col("b2") - F.lit(5)) # 4. net = 2b - 5
    .select("a", "b", "b2", "net")             # 5. final contract
)
```

**Input:**

```python
df = spark.createDataFrame(
    [("alice", 10, "x", 1.5), ("bob", 25, "y", 2.5), ("carol", None, "z", 3.5)],
    ["a", "b", "c", "d"],
)
```

| a | b | c | d |
| :--- | ---: | :--- | ---: |
| alice | 10 | x | 1.5 |
| bob | 25 | y | 2.5 |
| carol | null | z | 3.5 |

**Output:**

| a | b | b2 | net |
| :--- | ---: | ---: | ---: |
| alice | 10 | 20 | 15 |
| bob | 25 | 50 | 45 |

- `carol` **dropped** by `isNotNull()`.
- `c`, `d` **pruned** by `select("a", "b")` — not read at all for Parquet.
- Catalyst **folds** both `withColumn`s + both `select`s into one projection; `net` is inlined as `(b * 2) - 5`.
- If you *didn't* filter nulls, the `carol` row would be `("carol", null, null, null)` — nulls propagate.
- `("dave", 0)` is **kept** (`0` is not null; `b2=0`, `net=-5`); `("erin", -3)` → `b2=-6`, `net=-11`.

---

## 12. Pitfall checklist

| Pitfall | Symptom | Fix |
| :--- | :--- | :--- |
| Filter after dropping filter column | `AnalysisException` | Filter first |
| Bare string in `filter` | Analysis error | `F.col("x") > 10` or `"x > 10"` |
| `"col" > 10` in Python | `TypeError` | `F.col("col") > 10` |
| Comma-packed `selectExpr` string | `ParseException` | One expression per argument |
| `selectExpr` without all columns | columns silently dropped | `selectExpr("*", ...)` or `withColumn` |
| Missing parens in `&`/`\|` | wrong precedence | `(cond1) & (cond2)` |
| `withColumn("x", "col")` | `AssertionError` | `F.col("col")` |
| `withColumnRenamed` / `drop` typo | silent no-op | check `df.columns` |
| `== None` | drops all rows | `isNull()` / `isNotNull()` |
| `F.lit(None)` alone | `NullType` mismatch | `.cast(...)` |
| Ambiguous column after join | `AMBIGUOUS_COLUMN_REFERENCE` | alias + qualify |
| `_jdf...logical() == ...logical()` | always `False` | `.analyzed().equals(...)` |
| Many `withColumn` calls | large plan / `StackOverflowException` | one `select` with aliases |
| UDF in predicate | no pushdown | built-in functions |
| `"*"` in `select("a","*")` | duplicates `a` | list columns explicitly |

---

## 13. One-sentence takeaways

1. **`select` picks columns, `filter` picks rows** — filter before you drop, join, or aggregate.
2. **`F.col()` returns a lazy `Column` node** — use it for anything composable; strings are shorthand only in column-list APIs.
3. **`F.lit(v)` is the constant `Column`** — needed wherever a fixed value meets a column operator.
4. **`withColumn` = keep all columns, add/replace one** — for a new column it equals `select("*", expr.alias(name))`; `selectExpr("a","b",expr)` only matches when the schema is exactly `a, b`.
5. **`selectExpr` takes one SQL expression per argument** — never comma-pack.
6. **Plans flow parsed → analyzed → optimized → physical** — compare at `.analyzed()` for "same query?", inspect `.optimizedPlan()` for performance.
7. **`==` on `_jdf.queryExecution()` proxies is broken** — use `.equals()` or `str()`.
8. **`null` propagates and `== None` drops everything** — use `isNull()`/`isNotNull()` and `F.coalesce`.