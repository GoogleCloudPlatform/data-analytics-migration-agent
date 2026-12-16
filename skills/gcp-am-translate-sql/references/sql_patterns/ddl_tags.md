---
pattern_id: "PAT-DBX-BQ-DDL-004"
title: "Databricks table tags to BigQuery table labels"
source_dialect: "Databricks Spark SQL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "CREATE [OR REPLACE] TABLE <table> ... (labels in gcp-dama-tablemap get)"
  - "ALTER TABLE <table> SET TAGS ('<key>' = '<value>', ...)"
  - "ALTER TABLE <table> UNSET TAGS ('<key>', ...)"
triggers:
  - "labels:"
  - "SET TAGS"
  - "UNSET TAGS"
covers: "Table tags only. Column tags (ALTER COLUMN ... SET TAGS) are NOT covered."
complexity: "LOW"
---

# Table tags to BigQuery labels

Applies when the target is BigQuery.

-   `gcp-dama-tablemap get <source_fqn> --technology databricks` (see step 2 of
    `SKILL.md`) returns the table's BigQuery labels in `labels` and the
    Databricks tags they were converted from in `sourceTags`.
-   `OPTIONS (labels = [...])` sets all labels at once, so always write the full
    list.
-   Column tags: keep the statement as a `-- TODO(tags):` comment.

## `CREATE [OR REPLACE] TABLE`

-   If `gcp-dama-tablemap get` returns `labels` for the table, add them to the
    statement's `OPTIONS`. This applies to every form: with a column list,
    `IF NOT EXISTS`, and `AS SELECT`.
-   If the Databricks statement itself sets table tags (inline tags), convert
    them as for `SET TAGS` below and merge them into the same `labels` list.
-   BigQuery `CREATE OR REPLACE TABLE` creates the table again with only the
    options in the statement, so without `labels` the table loses its labels.
-   BigQuery allows one `OPTIONS` clause. If the statement already has one (for
    example `description` from a `COMMENT`), add `labels` to it.
-   Clause order: `PARTITION BY`, `CLUSTER BY`, `OPTIONS`, then `AS <query>`.

```sql
-- Databricks:
CREATE OR REPLACE TABLE main.sales.customers AS
SELECT * FROM main.sales.customers_stg;

-- BigQuery (labels from gcp-dama-tablemap get):
CREATE OR REPLACE TABLE `acme-prod.sales.customers`
OPTIONS (labels = [("certified", ""), ("cost_center", "cc-1234"),
                   ("data_owner", "finance")]) AS
SELECT * FROM `acme-prod.sales.customers_stg`;
```

## `SET TAGS` / `UNSET TAGS`

Translate to `ALTER TABLE <table> SET OPTIONS (labels = [...])` with this list:

1.  Start from `labels` in `gcp-dama-tablemap get` (empty if there are none). If
    an earlier statement in the same script already changed this table's labels
    (`CREATE [OR REPLACE] TABLE`, `SET TAGS` or `UNSET TAGS`), start from the
    list that statement produced instead.
2.  `SET TAGS`: convert each tag of the statement and add it. It replaces the
    label with the same key.
3.  `UNSET TAGS`: the statement names Databricks tags (as in `sourceTags`), not
    label keys. Convert each name to its key and remove that label.
4.  If no label is left, write `SET OPTIONS (labels = [])`.

Convert a tag the same way as `gcp-dama-tablemap build`:

-   Key and value: lowercase, replace each run of characters other than `a-z`,
    `0-9`, `_` and `-` with one `_`, and remove `_` at the start and end.
-   Key: if it does not start with a letter, put `t_` in front.
-   A tag without a value gets the value `""`.
-   Check the 63-character limit after the steps above: on the cleaned key with
    `t_` if it was added, and on the cleaned value. For example, a 62-character
    tag name that starts with a digit becomes 64 characters long, while a longer
    name can fit once runs of spaces or other characters become one `_`.
-   A converted key or value longer than 63 characters is cut to 54 characters,
    then `_` and an 8-character hash that only `gcp-dama-tablemap build`
    computes. For such a key, use the key in `labels` that starts with the same
    54 characters. If there is none, or a converted `SET TAGS` value is that
    long, keep the statement as a `-- TODO(tags):` comment.
-   If two different tag names get the same key (check `sourceTags`; tag names
    are case-sensitive), or the table would have more than 64 labels, keep the
    statement as a `-- TODO(tags):` comment.

Examples (Databricks tag name or value, then the label key or value):

-   `Cost Center` becomes `cost_center`, and `CC-1234` becomes `cc-1234`.
-   `Data.Owner@Team` becomes `data_owner_team`, and `Finance Team` becomes
    `finance_team`.
-   `2024 Budget` becomes `t_2024_budget`, because it does not start with a
    letter.
-   `__Owner__` becomes `owner`, because `_` is removed at the start and end.
-   `-team` becomes `t_-team`, because `-` is kept and is not a letter.
-   `PII` without a value becomes the key `pii` with the value `""`.
-   `Région` becomes `r_gion`, and `Zürich` becomes `z_rich`, because non-ASCII
    letters become `_`.
-   `Owner` and `owner` on the same table both become `owner`. That is a
    collision, so keep the statement as a `-- TODO(tags):` comment.

```sql
-- gcp-dama-tablemap get: labels {certified: "", cost_center: cc-1234,
-- data_owner: finance}; sourceTags {certified: "", Cost Center: CC-1234,
-- data_owner: Finance}

-- Databricks (changed value and new tag):
ALTER TABLE main.sales.customers
SET TAGS ('Cost Center' = 'CC-9999', 'PII' = 'Yes');
-- BigQuery:
ALTER TABLE `acme-prod.sales.customers`
SET OPTIONS (labels = [("certified", ""), ("cost_center", "cc-9999"),
                       ("data_owner", "finance"), ("pii", "yes")]);

-- Databricks (tag 'Cost Center' is label key cost_center):
ALTER TABLE main.sales.customers UNSET TAGS ('Cost Center');
-- BigQuery:
ALTER TABLE `acme-prod.sales.customers`
SET OPTIONS (labels = [("certified", ""), ("data_owner", "finance")]);

-- Databricks (removes the last tags):
ALTER TABLE main.sales.customers
UNSET TAGS ('certified', 'Cost Center', 'data_owner');
-- BigQuery:
ALTER TABLE `acme-prod.sales.customers` SET OPTIONS (labels = []);
```

## Verification

After the DDL runs, the table's labels must equal the last list written:

```sql
SELECT option_value
FROM `<project>.<dataset>`.INFORMATION_SCHEMA.TABLE_OPTIONS
WHERE table_name = '<table>' AND option_name = 'labels';
```

`option_value` lists them as `[STRUCT("cost_center", "cc-1234"), ...]`. No
`labels` row means the table has no labels.
