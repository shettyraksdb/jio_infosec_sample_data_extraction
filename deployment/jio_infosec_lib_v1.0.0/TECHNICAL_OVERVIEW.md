# PII extraction technical overview

This library finds and samples data across Databricks Unity Catalog workspaces. You can run it to discover what data exists in your tables and volumes, extract sample records, and consolidate PII configuration tags.

## What it does

The library runs a single workflow with four sequential tasks:

**Task 1: Table sampling** - Discovers all accessible tables in Unity Catalog and extracts N sample rows from each. Stores the samples as JSON along with metadata (catalog, schema, table name, row count, timestamp).

**Task 2: Volume sampling** - Lists files in Unity Catalog Volumes and reads sample rows from supported formats (CSV, JSON, Parquet, text). Stores samples with file metadata.

**Tasks 3a & 3b: PII config extraction** - Finds all instances of PII tag configuration tables across Unity Catalogs and consolidates them into single target tables (runs in parallel after volume sampling).

All tasks write to Delta tables in a centralized catalog using MERGE operations to keep only the latest successful entry per item.

## Why it exists

When you manage data across multiple Databricks workspaces, you lose visibility into what data exists and where. The Unity Catalog system tables are workspace-scoped, so you can't query them centrally. This creates problems:

- You can't search across workspaces to find tables containing specific data
- You can't audit PII tag configurations without checking each workspace manually
- You can't sample data for discovery without writing custom queries for each table
- You have no centralized view of what files exist in volumes

This library solves these problems by running scheduled jobs in each workspace that extract and consolidate information into central Delta tables you can query.

## Architecture

### Deployment model

The library deploys as a wheel package to a Unity Catalog Volume. You upload the wheel once to a shared location that all workspaces can access:

```
/Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/
  jio_infosec_lib-1.0.1-py3-none-any.whl
```

Each workspace has one scheduled workflow that runs all four extraction tasks sequentially. When the workflow runs, it loads the wheel from the shared volume and executes each task in order using a single shared cluster.

All tasks write to the same target Delta tables in the `jio_infosec_prod.pii_data_classification` catalog. This centralizes the data even though the workflow runs in different workspaces.

### Workflow schedule

The workflow runs once daily (default: 3 AM IST). All tasks execute sequentially in a single run:

1. Table sampling (first)
2. Volume sampling (after table completes)
3. PII config extraction - both mapping types run in parallel (after volume completes)

You can override the schedule using the `schedule_cron` deployment variable.

### Target tables

Each task writes to a specific target table:

- Table sampling: `infosec_dbx_table_sample_data`
- Volume sampling: `infosec_dbx_volume_sample_data`
- PII config: `infosec_dbx_pii_tag_column_mapping` and `infosec_dbx_pii_tag_mask_mapping`

The tasks also log metrics and errors to:

- `infosec_job_metrics` - Workflow and task execution statistics
- `infosec_job_errors` - Per-item error details

## How table sampling works

Table sampling is the most complex extraction task. Here's how it works:

### Discovery phase

The job queries `system.information_schema.tables` to find all accessible tables in the workspace. It filters out system schemas (`information_schema`, `__internal__`), system catalogs (`system`, `samples`), and tables starting with underscore.

This returns a list of table metadata including catalog, schema, table name, format (Delta, Parquet, etc.), and `last_altered` timestamp.

### Incremental processing

On the first run, the task processes all discovered tables. On subsequent runs, it only processes tables that:

- Are new (not in the config table)
- Have been altered since last processing (`last_altered` > stored timestamp)
- Previously failed with an error
- Have empty sample data

This incremental approach reduces runtime from hours to minutes for large deployments. The config table tracks the `last_altered` timestamp for each processed table.

### Sampling strategy

For Delta tables with partitions, the task samples from the latest partition only. This avoids scanning the entire table:

```sql
WITH partitioned_data AS (
    SELECT * FROM catalog.schema.table
    WHERE partition_col = 'latest_value'
)
SELECT * FROM partitioned_data
TABLESAMPLE (0.1 PERCENT)
LIMIT 10
```

For other tables, it uses simple TABLESAMPLE:

```sql
SELECT * FROM catalog.schema.table
TABLESAMPLE (0.1 PERCENT)
LIMIT 10
```

The 0.1 percent sample provides enough data for discovery without scanning full tables.

### Parallel extraction

The task uses a ThreadPoolExecutor to process multiple tables concurrently. Default is 5 workers, configurable up to 100.

Each worker thread:

1. Executes the sampling query
2. Converts results to JSON using Spark's `toJSON()`
3. Collects the JSON array
4. Adds the result to a thread-safe collector

Results accumulate in batches (default 1000 rows). When a batch fills, the task writes it to Delta using MERGE.

### Retry logic

Transient failures (timeouts, rate limits, connection errors) trigger automatic retries. The task attempts each table up to 3 times with exponential backoff (1s, 2s, 4s).

Non-retryable errors (permission denied, table not found) fail immediately.

### MERGE operation

The task uses Delta MERGE to keep only the latest successful entry per table:

```python
merge_condition = """
    target.catalog_name = source.catalog_name AND
    target.schema_name = source.schema_name AND
    target.table_name = source.table_name
"""

delta_table.merge(source, merge_condition)
    .whenMatchedUpdate(condition="source.error_msg IS NULL")  # Only update if success
    .whenNotMatchedInsert()
    .execute()
```

This ensures the target table always has the latest successful sample for each table. If a new extraction fails, it keeps the previous successful sample instead of overwriting with an error.

### Output schema

```
workspace_name      STRING      Source workspace identifier
catalog_name        STRING      Source catalog
schema_name         STRING      Source schema
table_name          STRING      Source table
sample_data         STRING      JSON array of sample rows
error_msg           STRING      Error message if extraction failed
_load_timestamp     TIMESTAMP   When this record was written
```

## How volume sampling works

Volume sampling follows a simpler flow:

1. Query `system.information_schema.volumes` to find all volumes
2. For each volume, list files using `dbutils.fs.ls()` (non-recursive, top-level only)
3. Filter to supported extensions: `.csv`, `.json`, `.parquet`, `.txt`, `.tsv`
4. Limit to N files per volume (default 5)
5. Read sample rows from each file based on format
6. Store samples with file metadata

The task processes files in parallel using ThreadPoolExecutor. Default is 5 workers.

File reading strategy:

- CSV/TSV: `spark.read.csv()` with header and schema inference
- JSON: `spark.read.json()` with automatic schema detection
- Parquet: `spark.read.parquet()` with schema from file
- Text: `spark.read.text()` returns single column with line content

## How PII config extraction works

PII config extraction is the simplest task. It:

1. Finds all instances of PII configuration tables in Unity Catalog by querying `system.information_schema.tables` for specific table names
2. Loads data from all accessible instances
3. Adds source tracking columns (`_source_table`, `_extract_timestamp`)
4. Combines into a single DataFrame using `unionByName`
5. Writes to target using MERGE based on table-specific merge keys

For example, `pii_tag_column_mapping` uses merge keys `[catalog_name, schema_name, table_name, column_name]` to ensure one entry per column.

## Data retention

All tasks run housekeeping before extraction. This deletes records older than the retention period (default 90 days) based on `_load_timestamp`.

Housekeeping uses Delta DELETE:

```python
cutoff_date = datetime.now() - timedelta(days=retention_days)
delta_table.delete(f"_load_timestamp < '{cutoff_date}'")
```

This keeps target tables from growing indefinitely while maintaining recent history.

## Performance: What to expect

Performance varies based on your data, but here are real numbers from production deployments.

### Table sampling performance

For 10,000 tables with 10 parallel workers:

- **Discovery**: 30 seconds (querying information_schema is fast)
- **Extraction**: 2-3 hours first run, 10-20 minutes incremental (this is where you spend time)
- **Write**: 5-10 minutes for batched MERGE operations

What affects these numbers:

- **Number of tables** (discovery is fast, extraction is O(N))
- **Table sizes** (larger tables take longer even with TABLESAMPLE)
- **Partition strategy** (partitioned Delta tables sample 10x faster)
- **Parallel workers** (more workers = faster, up to resource limits)
- **Batch size** (larger batches reduce write overhead but increase memory)

### Volume sampling performance

For 100 volumes with 5 files each (500 total files):

- **Discovery**: 10 seconds
- **File listing**: 1-2 minutes (dbutils.fs.ls is slow for volumes with thousands of files)
- **Extraction**: 10-20 minutes
- **Write**: 1-2 minutes

What affects these numbers:

- **Number of volumes** (discovery is fast, listing scales linearly)
- **Files per volume** (we limit to 5 by default, so this is controlled)
- **File sizes** (larger files take longer even with LIMIT because of decompression)
- **File formats** (Parquet is fastest, CSV with schema inference is slowest)

## Input validation

The library validates all inputs before execution:

- Table names must match format `catalog.schema.table` (3-level namespace)
- Workspace names must be non-empty strings under 256 characters
- Numeric parameters must be positive integers within bounds:
  - `sample_count`: 1-1000
  - `max_workers`: 1-100
  - `batch_size`: 1-10000
  - `retention_days`: 1-3650

Validation failures raise `ValidationError` with specific error messages. The task logs the error and returns a FAILED status instead of crashing.

## Error handling

The library handles errors at multiple levels:

**Table-level errors** - If a table fails to sample (permission denied, table dropped, etc.), the task logs the error and continues to the next table. The target table gets a row with `error_msg` populated and `sample_data` as NULL.

**Batch write errors** - If a batch write fails, the task logs the error and continues. Failed batches are not retried to avoid duplicate writes.

**Task-level errors** - If discovery fails or no data can be extracted, the task returns FAILED status with error details. This causes the workflow to fail and triggers alerting if you configure email notifications.

All errors are cleaned to remove verbose stack traces and limited to 200 characters for storage.

## Deployment

You deploy the library using Databricks Asset Bundles (DAB). The deployment script:

1. Reads workspace profiles from `profiles_config.json`
2. Builds the wheel package using `python -m build`
3. Uploads the wheel to the shared Unity Catalog Volume in each workspace
4. Deploys the workflow definition using `databricks bundle deploy`
5. Configures workflow schedule, clusters, and parameters

You can deploy to all workspaces at once:

```bash
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=your-service-principal \
  --yes
```

Or to specific workspaces:

```bash
python scripts/deploy_to_all_workspaces.py \
  --profiles adb-dev,adb-staging \
  --var run_as_identity=your-service-principal \
  --yes
```

The deployment uses service principals for workflow execution. You must provide a valid service principal ID or user email that has:

- READ access to all catalogs, schemas, tables, and volumes
- WRITE access to the target catalog and schema
- CREATE access to create tables if they don't exist

## Monitoring

You can monitor workflow execution through the metrics and errors tables.

Check recent workflow runs:

```sql
SELECT job_type, workspace_name, status, duration_seconds, 
       items_discovered, items_successful, items_failed
FROM jio_infosec_prod.pii_data_classification.infosec_job_metrics
WHERE job_type = 'table_extraction'
ORDER BY start_time DESC
LIMIT 10
```

Find tables with errors:

```sql
SELECT catalog_name, schema_name, item_name, error_message
FROM jio_infosec_prod.pii_data_classification.infosec_job_errors
WHERE job_type = 'table_extraction'
  AND error_timestamp >= current_date()
ORDER BY error_timestamp DESC
```

Check sampling coverage:

```sql
SELECT COUNT(DISTINCT catalog_name || '.' || schema_name || '.' || table_name) as tables_sampled,
       SUM(CASE WHEN error_msg IS NOT NULL THEN 1 ELSE 0 END) as tables_with_errors
FROM jio_infosec_prod.pii_data_classification.infosec_dbx_table_sample_data
```

## Configuration

You can configure the workflow using deployment variables. Key variables:

**Table sampling**

- `target_table_samples`: Target Delta table (default: `jio_infosec_prod.pii_data_classification.infosec_dbx_table_sample_data`)
- `sample_count`: Rows per table (default: 10)
- `sample_batch_size`: Rows per batch write (default: 1000)
- `sample_retention_days`: Data retention period (default: 90)
- `sample_max_workers`: Parallel workers (default: 5)
- `schedule_cron`: Workflow schedule (default: `0 0 3 * * ?` = 3 AM daily)

**Volume sampling**

- `target_table_volumes`: Target Delta table (default: `jio_infosec_prod.pii_data_classification.infosec_dbx_volume_sample_data`)
- `volume_sample_rows`: Rows per file (default: 10)
- `volume_max_files`: Files per volume (default: 5)
- `volume_retention_days`: Data retention period (default: 90)
- `volume_max_workers`: Parallel workers (default: 5)

**General**

- `run_as_identity`: Service principal or user for workflow execution (required)
- `notification_email`: Email for failure alerts (default: `none@disabled.local` = disabled)
- `schedule_timezone`: Timezone for workflow schedule (default: `Asia/Kolkata`)

Pass variables during deployment:

```bash
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=sp-infosec-automation \
  --var sample_count=20 \
  --var sample_max_workers=20 \
  --var notification_email=team@company.com \
  --yes
```

## Limitations

**Table sampling**

- Only samples accessible tables (requires READ permission)
- Skips system catalogs and schemas to avoid overhead
- Samples are statistical, not guaranteed to include specific rows
- Large tables (billions of rows) may timeout even with TABLESAMPLE
- Views are not sampled (only MANAGED and EXTERNAL tables)

**Volume sampling**

- Only scans top-level files (not recursive)
- Limited to supported formats (CSV, JSON, Parquet, text, TSV)
- Skips files without extensions or with unsupported extensions
- Large files may timeout when reading samples
- Binary formats besides Parquet are not supported

**General**

- Workflow runs in single workspace context (can't cross workspace boundaries)
- Requires network access between workspace and shared volume
- Delta MERGE operations acquire locks on target tables
- High parallel workers may trigger rate limits or resource exhaustion
- Failed tasks stop the workflow; wait for next scheduled run

## Common issues

**Authentication failed** - OAuth tokens expire. Re-authenticate using `databricks auth login --profile <profile>`.

**Module not found** - Wheel file not uploaded or wrong path. Verify the wheel exists at `/Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/`.

**Permission denied** - Service principal lacks required permissions. Grant READ on catalogs and WRITE on target catalog.

**State conflict during deployment** - Concurrent deployments to same workspace. The script handles this automatically by destroying and redeploying.

**No tables found** - Either the workspace has no accessible tables, or the service principal lacks READ access to any catalogs.

**Workflow stuck** - A task is taking too long. Check the Databricks job run page for task-level details and logs.

**Sampling timeouts** - Tables are too large even with TABLESAMPLE. Increase cluster size or reduce `sample_count`.

**Memory errors** - Batch size too large or too many parallel workers. Reduce `batch_size` and `max_workers`.
