# Table-mapping configuration (`*.config.yaml`) usage, format and examples

## Contents

-   [Usage](#usage)
-   [Format](#format)
-   [Examples](#examples)

## Usage

Configuration files under
`migration/table-mappings/databricks/[<namespace>/]*.config.yaml` (such as
`migration/table-mappings/databricks/tables.config.yaml` for shared rules across
all namespaces and
`migration/table-mappings/databricks/<namespace>/*.config.yaml` for
namespace-specific overrides) describe how tables from the source system (e.g.,
Databricks) are mapped to Google Cloud Platform (GCP) after migration, including
their destination format and location, and are compiled into `mappings/` by
`gcp-dama-tablemap build --technology databricks`.

***IMPORTANT*** Consult these configuration files (and the compiled mappings via
`gcp-dama-tablemap`) *ALWAYS* when you're migrating any source code file,
notebook, etc., because they affect the Spark SQL translation and the translated
code could be wrong if it uses wrong catalog/schema/table names or wrong table
format.

## Format

Each file uses the `object_rewriter` or `experimental_object_rewriter` type,
consistent with BigQuery Migration Service (BQMS) configuration YAML, and
supports specific source and destination extensions used in Databricks
migrations. See the "Entity selection" and "Output name mapping" sections of
`tables-yaml-file-format.md` for the standard BQMS `match` and `outputName`
rules.

```yaml
type: experimental_object_rewriter
relation:
  - match:
      # Source specification
      [source_matching_fields]
    [destination_specification]
```

### Source Matching

**Source** can be matched by name or by location.

#### 1. Matching by Name (e.g., Unity Catalog)

Use standard BQMS fields for name matching:

- `database`: Matches the source catalog name.
- `schema`: Matches the source schema/dataset name.
- `relation`: Matches the source table name.

You can also use regex equivalents for pattern matching:

- `databaseRegex`
- `schemaRegex`
- `relationRegex`

Example matching a specific Unity table:

```yaml
- match:
    database: marketing
    schema: digital
    relation: campaigns
```

Example matching all tables in a specific schema using regex:

```yaml
- match:
    database: marketing
    schema: digital
    relationRegex: ".*"
```

#### 2. Matching by Location

For external tables, use `uri` or `uriRegex` in the `match` block to match the
source table's `storage_location` (or `location`) URI from the dump (including
its scheme, such as `dbfs:/`, `abfss://`, or `s3://`). Tables without a storage
URI do not match `uri` or `uriRegex`.

-   `uri`: Exact full-string match against a single table's storage URI.
-   `uriRegex`: Case-insensitive RE2 `fullmatch` pattern against the storage URI
    (use this to match a cloud mount or directory prefix).

Example matching a single table's exact storage URI:

```yaml
- match:
    uri: "dbfs:/mnt/marketing/digital/campaigns"
```

Example matching all tables under a cloud mount prefix using regex:

```yaml
- match:
    uriRegex: "dbfs:/mnt/marketing/.*"
```

### Destination Specification

At most **one** destination block (`outputName`, `biglakeIceberg`,
`biglakeHive`, `biglakeDelta`, or `location`) may be specified on a single rule.
To set both a target table name (via `outputName` or `biglake*`) and a target
Cloud Storage `location` on the same table, write two separate rules in
`relation:`. `outputName` and `biglake*` fields interpolate `${database}`,
`${schema}`, and `${relation}` from the globally transformed source names;
`location.uri` (like `gcs_data_path` and `external.locations`) interpolates the
original source names.

#### 1. BigQuery (Standard BQMS Compatible)

Use standard `outputName` to map to a native BigQuery table
(`targetName: <database>.<schema>.<relation>`):

```yaml
    outputName:
      database: marketing-warehouse # BQ Project
      schema: "${schema}"           # BQ Dataset
      relation: "${relation}"       # BQ Table
```

#### 2. BigLake Iceberg (Extension)

Use `biglakeIceberg` to map to a BigLake Iceberg table. Sets
`targetName: <catalog>.<namespace>.<table>`,
`targetArchitecture: lakehouse_external`, and `targetFormat: iceberg` (`project`
is optional, accepted for compatibility, and not written to the compiled
mapping):

```yaml
    biglakeIceberg:
      project: marketing-warehouse
      catalog: marketing
      namespace: "${schema}"
      table: "${relation}"
```

#### 3. BigLake Hive (Extension)

Use `biglakeHive` to map to a BigLake Hive table. Sets
`targetName: <catalog>.<database>.<table>`,
`targetArchitecture: lakehouse_external`, and `targetFormat: hive` (`project` is
optional, accepted for compatibility, and not written to the compiled mapping):

```yaml
    biglakeHive:
      project: marketing-warehouse
      catalog: marketing
      database: "${schema}"
      table: "${relation}"
```

#### 4. BigLake Delta (Extension)

Use `biglakeDelta` to map to a BigLake Delta table in BigQuery. Sets
`targetName: <project>.<dataset>.<table>`,
`targetArchitecture: lakehouse_external`, and `targetFormat: delta`:

```yaml
    biglakeDelta:
      project: marketing-warehouse
      dataset: "${schema}"
      table: "${relation}"
```

#### 5. External Location (Extension)

Use `location` to set the target Cloud Storage URI (`targetLocations: [<uri>]`):

```yaml
    location:
      uri: "gs://marketing/${schema}/${relation}"
```

## Examples

### Single table mapping of Unity table to BigQuery table:

```yaml
type: experimental_object_rewriter
relation:
  - match:
      database: marketing
      schema: digital
      relation: campaigns
    outputName:
      database: marketing
      schema: digital
      relation: campaigns
```

### Wildcard table mapping for all tables and schemas in Unity catalog `marketing` to BigQuery tables and datasets in GCP project `marketing-gcp`:

```yaml
type: experimental_object_rewriter
relation:
  - match:
      database: marketing
    outputName:
      database: marketing-gcp
```

### Mapping for all tables in Databricks cloud mount to GCS bucket:

```yaml
type: experimental_object_rewriter
relation:
  - match:
      uriRegex: "dbfs:/mnt/marketing/.*"
    location:
      uri: "gs://marketing/${schema}/${relation}"
```

### Mapping a specific Databricks cloud mount path to BigQuery:

```yaml
type: experimental_object_rewriter
relation:
  - match:
      uri: "dbfs:/mnt/marketing/digital/campaigns"
    outputName:
      database: marketing
      schema: digital
      relation: campaigns
```
