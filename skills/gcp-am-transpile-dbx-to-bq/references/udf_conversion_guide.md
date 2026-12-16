# UDF Conversion Guide (PySpark & SparkSQL to BigQuery / dbt)

This reference defines the workflow for handling PySpark UDFs (`@F.udf`,
`F.udf(...)`, `@F.pandas_udf`, `spark.udf.register(...)`) during
`gcp-am-transpile-dbx-to-bq` migrations.

## Contents

-   [1. Two-Phase UDF Handling Workflow](#1-two-phase-udf-handling-workflow)
-   [2. Three-Tier Conversion Hierarchy](#2-three-tier-conversion-hierarchy)
-   [3. Unit Testing Converted UDFs](#3-unit-testing-converted-udfs)

## 1. Two-Phase UDF Handling Workflow

### Phase A — Stubbing UDFs During `sqlframe` SQL Extraction (Step 2)

Because `sqlframe` compiles PySpark DataFrame API calls into SQL ASTs without a
Python worker runtime, it cannot evaluate arbitrary Python functions wrapped in
`@F.udf` or `@F.pandas_udf`.

When decomposing the source PySpark script:

1.  Extract the full Python function definition (`def <udf_name>(...): ...`),
    decorator return type, and docstring for conversion in Step 3.
2.  Replace the UDF in the `sqlframe` extraction script with a symbolic
    `sqlglot.exp.Anonymous` placeholder (`__UDF_<NAME>__(col1, col2)`):

```python
from sqlframe.standalone.column import Column
import sqlglot.expressions as exp

def stub_udf(udf_name: str):
    """Creates a symbolic UDF placeholder for SQLFrame SQL extraction."""
    def _to_expr(c):
        if isinstance(c, Column):
            return c.expression
        if isinstance(c, str):
            return F.col(c).expression
        return exp.convert(c)

    def _wrapper(*cols):
        exprs = [_to_expr(c) for c in cols]
        return Column(exp.Anonymous(this=f"__UDF_{udf_name.upper()}__", expressions=exprs))
    return _wrapper

# Note: Plain string arguments (e.g. normalize_ticker("symbol")) are treated as
# column names matching PySpark's @F.udf semantics; wrap constant string literals
# in F.lit(...) (e.g. normalize_ticker(F.lit("USD"))).

# Example usage during extraction:
normalize_ticker = stub_udf("normalize_ticker")
df_out = df.withColumn("clean_symbol", normalize_ticker(F.col("symbol")))

# Emit SparkSQL with the symbolic UDF placeholder:
# SELECT ..., __UDF_NORMALIZE_TICKER__(symbol) AS clean_symbol FROM ...
sql_spark = df_out.sql(dialect="spark", optimize=True)
```

The BigQuery translation process (`gcp-am-translate-sql`) preserves unknown
function calls like `__UDF_<NAME>__(...)` during SQL translation so they can be
replaced in Phase B.

### Phase B — Converting UDFs to Native GoogleSQL, dbt Macros, or BigQuery UDFs (Step 3)

In Step 3, inspect each extracted Python UDF and convert it according to the
**3-Tier Conversion Hierarchy** below (ordered from highest performance and
lowest operational overhead to most general).

## 2. Three-Tier Conversion Hierarchy

### Tier 1: Native GoogleSQL Expressions & dbt Jinja Macros (Preferred)

Whenever a Python UDF performs string manipulation, regular expressions, date
parsing, null coalescing, arithmetic, JSON extraction, or `if/elif/else`
branching, convert it into **pure GoogleSQL**—either inlined directly or wrapped
in a reusable **dbt Jinja macro** inside `macros/udfs.sql`.

*   **Zero UDF Invocation Overhead**: Executes natively in BigQuery's vectorized
    C++ query engine.
*   **Zero IAM / Routine Deployment Dependencies**: Requires no
    `CREATE FUNCTION` permissions or Cloud Resource connections.

#### Example: Conditional String & Regex Normalization UDF $\rightarrow$ dbt Macro

**Source PySpark UDF**:

```python
@F.udf(returnType=T.StringType())
def standardize_phone(raw_phone: str, country_code: str) -> str:
    if not raw_phone:
        return None
    digits = re.sub(r"[^0-9]", "", raw_phone)
    if country_code == "US" and len(digits) == 10:
        return f"+1{digits}"
    elif len(digits) > 10:
        return f"+{digits}"
    return None
```

**Target dbt Macro (`macros/udfs.sql`)**:

```sql
{% macro standardize_phone(raw_phone_col, country_code_col) %}
  CASE
    WHEN {{ raw_phone_col }} IS NULL THEN NULL
    WHEN {{ country_code_col }} = 'US'
      AND LENGTH(REGEXP_REPLACE({{ raw_phone_col }}, r'[^0-9]', '')) = 10
      THEN CONCAT('+1', REGEXP_REPLACE({{ raw_phone_col }}, r'[^0-9]', ''))
    WHEN LENGTH(REGEXP_REPLACE({{ raw_phone_col }}, r'[^0-9]', '')) > 10
      THEN CONCAT('+', REGEXP_REPLACE({{ raw_phone_col }}, r'[^0-9]', ''))
    ELSE NULL
  END
{% endmacro %}
```

**Usage in `models/silver/customers.sql`**: Replace
`__UDF_STANDARDIZE_PHONE__(raw_phone, country_code)` with:

```sql
{{ standardize_phone('raw_phone', 'country_code') }} AS standardized_phone
```

### Tier 2: BigQuery Persistent SQL or JavaScript UDFs

When a UDF contains iterative loops (`for`, `while`), recursive algorithms, or
complex state transitions that cannot be expressed cleanly as a single SQL
`CASE` / `ARRAY` expression, but does **not** require Python scientific
libraries (`numpy`, `scipy`):

1.  Write a BigQuery Persistent SQL UDF or JavaScript UDF (`LANGUAGE js`).
2.  Register the `CREATE OR REPLACE FUNCTION` DDL in a dbt macro
    (`macros/udfs.sql`) and configure it to run via `on-run-start` in
    `dbt_project.yml` (or a model `pre_hook`). Ensure the target dataset is an
    isolated dev/scratch schema or obtain explicit user confirmation before
    executing `on-run-start` DDL against a shared dataset:

```sql
{% macro create_custom_checksum_udf() %}
  CREATE OR REPLACE FUNCTION `{{ target.project }}.{{ target.schema }}.luhn_checksum`(card_num STRING)
  RETURNS BOOL
  LANGUAGE js AS R"""
    if (!card_num) return false;
    const digits = card_num.replace(/\D/g, '');
    let sum = 0;
    let shouldDouble = false;
    for (let i = digits.length - 1; i >= 0; i--) {
      let digit = parseInt(digits.charAt(i), 10);
      if (shouldDouble) {
        if ((digit *= 2) > 9) digit -= 9;
      }
      sum += digit;
      shouldDouble = !shouldDouble;
    }
    return (sum % 10) === 0;
  """;
{% endmacro %}
```

### Tier 3: BigQuery Managed Python 3.11 UDFs (`@F.pandas_udf` & Third-Party Libraries)

When a PySpark UDF or `@F.pandas_udf` relies on `pandas`, `numpy`, `scipy`,
`pyarrow`, or complex Python logic that cannot be translated to SQL or
JavaScript:

1.  Create a **BigQuery Managed Python UDF** (`LANGUAGE python` with `OPTIONS`
    specifying `runtime_version="python-3.11"`, `entry_point="..."`, and
    `packages=[...]`).
2.  Note that for vectorized `@F.pandas_udf` functions taking `pd.Series`
    inputs, either:
    *   Rewrite the function signature to scalar row inputs if per-row execution
        is sufficient, or
    *   Configure a BigQuery Python UDF or Cloud Run Remote Function for batch
        vectorized evaluation.

```sql
{% macro create_python_pricing_udf() %}
  CREATE OR REPLACE FUNCTION `{{ target.project }}.{{ target.schema }}.black_scholes_call`(
    spot FLOAT64, strike FLOAT64, rate FLOAT64, vol FLOAT64, expiry FLOAT64
  )
  RETURNS FLOAT64
  LANGUAGE python
  OPTIONS (
    runtime_version = "python-3.11",
    entry_point = "compute_call_price",
    packages = ["scipy", "numpy"]
  )
  AS '''
import numpy as np
from scipy.stats import norm

def compute_call_price(spot: float, strike: float, rate: float, vol: float, expiry: float) -> float:
    if spot is None or strike is None or vol is None or expiry is None or expiry <= 0:
        return None
    d1 = (np.log(spot / strike) + (rate + 0.5 * vol ** 2) * expiry) / (vol * np.sqrt(expiry))
    d2 = d1 - vol * np.sqrt(expiry)
    return float(spot * norm.cdf(d1) - strike * np.exp(-rate * expiry) * norm.cdf(d2))
''';
{% endmacro %}
```

## 3. Unit Testing Converted UDFs

Because the independent unit-test subagent in Step 5 derives expected outputs
from the **original Python UDF code** in the source notebook, running
`dbt test --select "test_type:unit"` automatically verifies that your Tier 1
GoogleSQL expression, Tier 2 JS UDF, or Tier 3 Managed Python UDF produces
identical results to the original PySpark UDF across all test cases.
