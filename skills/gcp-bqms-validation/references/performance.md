# Advanced Performance Optimization

## Contents

-   [1. Maximum Concurrency (`maxConcurrency`)](#1-maximum-concurrency-maxconcurrency)
-   [2. Skip Sorting Randomization (`skipRandomization`)](#2-skip-sorting-randomization-skiprandomization)

Fine-tune execution speed and limit resource consumption when validating highly
active or massive systems:

## 1. Maximum Concurrency (`maxConcurrency`)

Control the level of parallel execution across tasks (slices, query chunks,
schema retrievals). Increase this for faster processing if your target BigQuery
and source JDBC connections support high parallel workloads, or decrease it if
you hit connection limits:

```yaml
# Global setting
maxConcurrency: 10

tables:
  - sourceTable:
      name: users
    targetTable:
      name: users_target
    # Specific table override
    maxConcurrency: 5
```

## 2. Skip Sorting Randomization (`skipRandomization`)

By default, when validating a subset of data using a sample size (e.g., 70,000
rows), the engine applies sorting randomization (`ORDER BY RANDOM()`) to ensure
the sample is highly representative and covers diverse data segments. However,
sorting massive datasets is extremely expensive.

-   **Setting**: `skipRandomization: true` (default is `false`)
-   **Benefit**: Instructs the engine to stream the sample using the database's
    natural physical order. This avoids a full table scan and sorting operation
    on the source database, reducing CPU usage on Databricks and returning
    queries in milliseconds.

### 💡 Recommendations: When to keep Randomization (`false`)

-   **Final Verification / Sign-off**: When you are preparing for final
    migration sign-off and need maximum confidence that the sample isn't biased
    toward just one physical partition or creation period.
-   **Detecting Sparse Mismatches**: If you suspect data skew or errors might
    only affect a tiny fraction of rows scattered throughout the historical
    timeline (e.g., only rows created on weekends, or specific customer
    cohorts), randomization is required to catch these edge cases.

### 💡 Recommendations: When to skip Randomization (`true`)

-   **Active Development / Iterative Debugging**: During the initial phases of
    migration when you are constantly changing schema, modifying types, or
    fixing basic logic, and you need sub-second feedback rather than waiting
    minutes for a heavy database shuffle.
-   **Slices where Sample Size $\ge$ Partition/Slice Size**: If you are already
    using parallel partitioning/slicing and the `partitionSize` is equal to or
    smaller than the `sampleSize` (meaning you are extracting 100% of that slice
    anyway), randomized sorting is completely redundant because every row in
    that slice is verified. The engine will automatically optimize and default
    this to `true` in those cases.
-   **Extremely Large Tables ($>$ 100M rows)**: When sorting the source table
    would cause query timeouts, JDBC connection crashes, or exceed your
    Databricks workspace resource allocation limits.

```yaml
tables:
  - sourceTable:
      name: large_fact_table
    targetTable:
      name: migrated_fact_table
    skipRandomization: true # Skips heavy sorting, highly recommended for massive tables
```
