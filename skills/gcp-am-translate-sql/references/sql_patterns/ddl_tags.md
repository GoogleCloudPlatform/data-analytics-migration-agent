---
pattern_id: "PAT-DBX-BQ-DDL-004"
title: "Databricks tags to BigQuery table labels and column descriptions"
source_dialect: "Databricks Spark SQL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "CREATE [OR REPLACE] TABLE <table> ... (labels or columns[].description in gcp-dama-tablemap get)"
  - "ALTER TABLE <table> SET TAGS ('<key>' = '<value>', ...)"
  - "ALTER TABLE <table> UNSET TAGS ('<key>', ...)"
  - "ALTER TABLE <table> {ALTER | CHANGE} [COLUMN] <column> SET TAGS ('<key>' = '<value>', ...)"
  - "ALTER TABLE <table> {ALTER | CHANGE} [COLUMN] <column> UNSET TAGS ('<key>', ...)"
  - "ALTER TABLE <table> {ALTER | CHANGE} [COLUMN] <column> COMMENT '<text>' (column with sourceTags)"
  - "COMMENT ON COLUMN <table>.<column> IS { '<text>' | NULL } (column with sourceTags)"
  - "COMMENT ON TABLE <table> COLUMN (<column> IS '<text>', ...) (columns with sourceTags)"
  - "SET TAG ON { TABLE <table> | COLUMN <table>.<column> } <key> [= '<value>']"
  - "UNSET TAG ON { TABLE <table> | COLUMN <table>.<column> } <key>"
triggers:
  - "labels:"
  - "description:"
  - "sourceTags:"
  - "SET TAGS"
  - "UNSET TAGS"
  - "SET TAG ON"
  - "UNSET TAG ON"
  - "COMMENT ON"
covers: "Table tags (BigQuery labels), and column comments and non-governed column tags (BigQuery column descriptions). Governed column tags are not migrated here."
complexity: "LOW"
---

# Tags to BigQuery labels and column descriptions

Applies when the target is BigQuery.

-   `gcp-dama-tablemap get <source_fqn> --technology databricks` (see step 2 of
    `SKILL.md`) returns the table's BigQuery labels in `labels` and the
    Databricks tags they were converted from in `sourceTags`. For each column,
    it returns the BigQuery description in `columns[].description`, the
    non-governed column tags it was built from in `columns[].sourceTags`, and,
    when the column has both, its comment in `columns[].sourceComment`.
-   `OPTIONS (labels = [...])` sets all labels at once and
    `OPTIONS (description = ...)` sets the whole column description, so always
    write the full value.
-   `SET TAG ON TABLE <table> <key> [= '<value>']` and
    `UNSET TAG ON TABLE <table> <key>` (Databricks Runtime 16.1 and later) are
    `ALTER TABLE <table> SET TAGS` and `UNSET TAGS` with one tag.
    `SET TAG ON COLUMN` and `UNSET TAG ON COLUMN` are the same on
    `ALTER COLUMN`. Translate them the same way.
-   `ALTER TABLE <table> CHANGE [COLUMN] <column> ...` and
    `ALTER TABLE <table> ALTER <column> ...` are other Databricks spellings of
    `ALTER COLUMN`. Translate them the same way.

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
-   Column descriptions in the same statement: see
    `Column descriptions in CREATE TABLE` below.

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

## Table `SET TAGS` / `UNSET TAGS`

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

## Column tags and column descriptions

BigQuery has no column labels, so `gcp-dama-tablemap build` writes the
non-governed tags of a column after its comment in `columns[].description`:
`<comment> | Tags: <tag>=<value>, <tag>`, or only `Tags: ...` without a comment.
When a column has both, `columns[].sourceComment` also holds the comment alone.
Governed tags (tag policies, and the Databricks system tags `system.*`,
`class.*`, `sap.*` and `ai.*`) are never in `columns[].sourceTags` or
`columns[].description`: they belong to the governance migration.

### Column descriptions in `CREATE TABLE`

-   Declare every column that has `columns[].description` with
    `OPTIONS (description = '<description>')`, copied without changes. This
    applies to every form: with a column list, `IF NOT EXISTS`, and the typed
    `CREATE TABLE (...) AS SELECT`.
-   `gcp-dama-tablemap get` prints YAML: copy the value that YAML reads, not the
    printed text. For example, the printed `"Caf\xE9 | Tags: tier=gold"` is
    `Café | Tags: tier=gold`. A line break is `\n` in a double-quoted value and
    an empty line in a single-quoted value.
-   `OPTIONS` comes last in a column definition: `<col> <type>`, then
    `GENERATED ... AS IDENTITY (...)`, `DEFAULT <expr>`, `NOT NULL`, and
    `OPTIONS (description = '...')`.
-   In the string literal, put a backslash before every backslash and every
    single quote, and write each line break as `\n`: for example, the
    description `It's C:\data` is written `'It\'s C:\\data'`.
-   BigQuery `CREATE OR REPLACE TABLE` creates the table again with only the
    column descriptions in the statement. Use the typed CTAS form when the
    column types are known; otherwise (for example `AS SELECT *`), follow the
    statement with one `ALTER TABLE <table>` that has an
    `ALTER COLUMN <col> SET OPTIONS (description = '...')` clause for each
    column, separated by commas (BigQuery rejects the same column twice in one
    statement).
-   `CREATE TABLE IF NOT EXISTS` leaves an existing table unchanged: for a
    development table that already exists, run the same `ALTER TABLE` statement.

For example, `gcp-dama-tablemap get main.crm.customers` returns the description
`Unique customer ID | Tags: domain=crm, owner=core_data` for `customer_id` (a
comment and two tags) and `Tags: certified, source_system=salesforce` for
`email` (only tags). This Databricks table:

```sql
CREATE TABLE IF NOT EXISTS main.crm.customers (
  customer_id BIGINT NOT NULL COMMENT 'Unique customer ID',
  email STRING
);
```

becomes, in BigQuery:

```sql
CREATE TABLE IF NOT EXISTS `acme-prod.crm.customers` (
  customer_id INT64 NOT NULL OPTIONS (
    description = 'Unique customer ID | Tags: domain=crm, owner=core_data'),
  email STRING OPTIONS (
    description = 'Tags: certified, source_system=salesforce')
);
```

### `ALTER COLUMN ... SET TAGS` / `UNSET TAGS` / `COMMENT` / `COMMENT ON`

Translate to
`ALTER TABLE <table> ALTER COLUMN <col> SET OPTIONS (description = ...)`, where
`<col>` is the column's `targetName`:

1.  Start from the comment and the tags of the column. If an earlier statement
    in the same script already changed them, start from its result. Otherwise,
    the tags are `columns[].sourceTags` (none if it is absent). The comment is
    `columns[].sourceComment` when the column has `sourceTags` (no comment if
    `sourceComment` is absent), and the whole `columns[].description` when it
    has none.
2.  Drop every governed tag from the statement: a key that starts with
    `system.`, `class.`, `sap.` or `ai.` (in any case), or that the migration
    plan or the user names as a governed tag. Name the dropped keys in a
    `-- TODO(tags): governed tag ... not migrated.` comment; if every tag of the
    statement is governed, the whole statement becomes that comment.
3.  `SET TAGS`: add each remaining tag, replacing the tag with the same name
    (names are case-sensitive). `UNSET TAGS`: remove each named tag.
    `COMMENT '<text>'` or `COMMENT ON COLUMN <table>.<column> IS '<text>'`:
    replace the comment (an empty text or `IS NULL` removes it).
    `COMMENT ON TABLE <table> COLUMN (<column> IS '<text>', ...)` does this for
    each column it names: write one `ALTER TABLE` with an `ALTER COLUMN` clause
    per column.
4.  Write the description as `tablemap build` does. Every line break in the
    comment, including `\r\n`, `\r`, U+0085, U+2028 and U+2029, is one line
    feed. With tags, remove whitespace at the start and end of the comment and
    write `<comment> | Tags: <tags>`, where `<tags>` lists the tags sorted by
    name (in Unicode code point order, so uppercase first), each as
    `<tag>=<value>`, or `<tag>` when the value is empty, separated by a comma
    and a space. In a value, every line break becomes a space, and whitespace at
    its start and end is removed. Without a comment (or with only whitespace),
    write only `Tags: <tags>`; without tags, only the comment. If it is longer
    than 1,024 characters, keep the first 1,021 and add `...`; like BigQuery,
    count a character outside the Basic Multilingual Plane (such as an emoji) as
    two. Escape the string literal as in `Column descriptions in CREATE TABLE`.
5.  If neither a comment nor a tag is left, write
    `SET OPTIONS (description = NULL)`.
6.  This translation cannot see the tag policies of the Databricks account.
    Return a `MEDIUM` `DATA_TYPE_SCHEMA_MISMATCH` warning naming each tag that a
    statement sets and that is in no `columns[].sourceTags` of the table, so
    that the user confirms it is not a governed tag.

For example, `gcp-dama-tablemap get main.crm.customers` returns:

-   `customer_id`: description
    `Unique customer ID | Tags: domain=crm, owner=core_data`, `sourceComment`
    `Unique customer ID` and `sourceTags` `{domain: crm, owner: core_data}`.
-   `email`: description `Tags: certified, source_system=salesforce` and
    `sourceTags` `{certified: '', source_system: salesforce}`.

The statements below run in this order in one script, so each one starts from
the result of the one before. Set a metadata tag and a governed tag on `email`,
in Databricks:

```sql
ALTER TABLE main.crm.customers
ALTER COLUMN email SET TAGS ('team' = 'growth', 'class.email_address' = '');
```

In BigQuery, plus a warning because `team` is in no `sourceTags`:

```sql
-- TODO(tags): governed tag 'class.email_address' not migrated.
ALTER TABLE `acme-prod.crm.customers`
ALTER COLUMN email SET OPTIONS (
  description = 'Tags: certified, source_system=salesforce, team=growth');
```

Add a comment to the tagged column, in Databricks:

```sql
ALTER TABLE main.crm.customers ALTER COLUMN email COMMENT 'Primary email';
```

In BigQuery:

```sql
ALTER TABLE `acme-prod.crm.customers`
ALTER COLUMN email SET OPTIONS (description =
  'Primary email | Tags: certified, source_system=salesforce, team=growth');
```

Remove the tags of `customer_id` one at a time, first with the Databricks
Runtime 16.1 syntax:

```sql
UNSET TAG ON COLUMN main.crm.customers.customer_id domain;
ALTER TABLE main.crm.customers ALTER COLUMN customer_id UNSET TAGS ('owner');
```

In BigQuery, `customer_id` keeps its comment:

```sql
ALTER TABLE `acme-prod.crm.customers` ALTER COLUMN customer_id
SET OPTIONS (description = 'Unique customer ID | Tags: owner=core_data');
ALTER TABLE `acme-prod.crm.customers`
ALTER COLUMN customer_id SET OPTIONS (description = 'Unique customer ID');
```

Remove the comment of `email`, then every tag, in Databricks:

```sql
ALTER TABLE main.crm.customers ALTER COLUMN email COMMENT '';
ALTER TABLE main.crm.customers ALTER COLUMN email
UNSET TAGS ('certified', 'source_system', 'team');
```

In BigQuery, no description is left at the end:

```sql
ALTER TABLE `acme-prod.crm.customers`
ALTER COLUMN email SET OPTIONS (
  description = 'Tags: certified, source_system=salesforce, team=growth');
ALTER TABLE `acme-prod.crm.customers`
ALTER COLUMN email SET OPTIONS (description = NULL);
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

Each column with a `columns[].description` must have exactly that description,
or the last one that a translated statement wrote. `INFORMATION_SCHEMA.COLUMNS`
has no description, so read `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`:

```sql
SELECT column_name, description
FROM `<project>.<dataset>`.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS
WHERE table_name = '<table>' AND field_path = column_name
ORDER BY column_name;
```

`description` is `NULL` for a column without a description.
