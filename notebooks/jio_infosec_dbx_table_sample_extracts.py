# Databricks notebook source
# MAGIC %md
# MAGIC # Table Sample Data Extraction
# MAGIC 
# MAGIC Extracts N sample records from all accessible tables across Unity Catalogs
# MAGIC and consolidates into a single target table with JSON-formatted sample data.
# MAGIC 
# MAGIC Features:
# MAGIC - Parallel processing for faster extraction
# MAGIC - Incremental writes every 1000 tables (prevents data loss on failure)
# MAGIC - Excludes system tables and information_schema tables
# MAGIC - Housekeeping: automatic cleanup of data older than retention period

# COMMAND ----------

# Parameters
dbutils.widgets.text("sample_count", "10", "Number of sample records per table")
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")
dbutils.widgets.text("workspace_name", "workspace", "Workspace identifier")
dbutils.widgets.text("max_workers", "10", "Maximum parallel workers for extraction")
dbutils.widgets.text("batch_size", "1000", "Number of tables to process before writing")
dbutils.widgets.text("retention_days", "90", "Days to retain data (older data will be deleted)")

# COMMAND ----------

import re
import json
import logging
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import lit, current_timestamp, col
from delta.tables import DeltaTable

# Suppress internal logs (py4j, spark internals)
logging.getLogger("py4j").setLevel(logging.ERROR)
logging.getLogger("py4j.java_gateway").setLevel(logging.ERROR)
logging.getLogger("pyspark").setLevel(logging.WARNING)

# Configure application logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Merge keys for the target table
MERGE_KEYS = ["workspace_name", "catalog_name", "schema_name", "table_name"]

# Schemas/catalogs to exclude
EXCLUDED_SCHEMAS = {'information_schema', '__internal__', 'default'}
EXCLUDED_CATALOG_PREFIXES = ('system', '__')

# Schema for sample data (includes error_msg for failed extractions)
SAMPLE_SCHEMA = StructType([
    StructField("workspace_name", StringType(), False),
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("sample_data", StringType(), True),
    StructField("error_msg", StringType(), True),
    StructField("_load_timestamp", TimestampType(), False)
])

# Thread-safe counters and results collector
class ThreadSafeCollector:
    def __init__(self):
        self.results = []
        self.successful = 0
        self.failed = 0
        self.processed = 0
        self.lock = Lock()
    
    def add_result(self, result: dict):
        with self.lock:
            # Add both successful and failed results to track errors
            self.results.append(result)
            if result.get("success"):
                self.successful += 1
            else:
                self.failed += 1
            self.processed += 1
            return self.processed
    
    def get_and_clear_results(self) -> list:
        with self.lock:
            results = self.results.copy()
            self.results = []
            return results
    
    def get_counts(self) -> tuple:
        with self.lock:
            return self.successful, self.failed, self.processed

# COMMAND ----------

def clean_error_message(error_msg: str) -> str:
    """Remove verbose error details."""
    if not error_msg:
        return error_msg
    if "JVM stacktrace:" in error_msg:
        error_msg = error_msg.split("JVM stacktrace:")[0].strip()
    error_msg = re.sub(r'\norg\.apache\.spark\.[^\n]*', '', error_msg)
    error_msg = re.sub(r'\s*SQLSTATE:\s*\w+\s*$', '', error_msg)
    return error_msg.strip()[:200]


def parse_target_table(full_table_name: str) -> dict:
    """Parse 3-level namespace: catalog.schema.table"""
    parts = full_table_name.strip().split(".")
    if len(parts) != 3:
        raise ValueError(f"Invalid target format: '{full_table_name}'. Expected: catalog.schema.table")
    return {
        "catalog": parts[0].strip(),
        "schema": parts[1].strip(),
        "table": parts[2].strip(),
        "full_name": full_table_name.strip()
    }


def should_exclude_table(catalog: str, schema: str, table: str) -> bool:
    """Check if a table should be excluded from sampling."""
    catalog_lower = catalog.lower()
    schema_lower = schema.lower()
    
    # Exclude system catalogs
    if catalog_lower.startswith(EXCLUDED_CATALOG_PREFIXES):
        return True
    
    # Exclude system schemas
    if schema_lower in EXCLUDED_SCHEMAS:
        return True
    
    # Exclude tables starting with underscore (internal tables)
    if table.startswith('_'):
        return True
    
    return False


def discover_tables() -> list:
    """
    Discover all accessible tables in Unity Catalog.
    Excludes system tables and information_schema tables.
    """
    query = """
        SELECT 
            table_catalog,
            table_schema,
            table_name,
            table_type
        FROM system.information_schema.tables
        WHERE table_type IN ('MANAGED', 'EXTERNAL')
        ORDER BY table_catalog, table_schema, table_name
    """
    
    try:
        tables_df = spark.sql(query)
        tables = []
        
        for row in tables_df.collect():
            catalog = row['table_catalog']
            schema = row['table_schema']
            table = row['table_name']
            
            if not should_exclude_table(catalog, schema, table):
                tables.append({
                    "catalog": catalog,
                    "schema": schema,
                    "table": table,
                    "full_path": f"`{catalog}`.`{schema}`.`{table}`"
                })
        
        return tables
    except Exception as e:
        logger.error(f"Failed to discover tables: {clean_error_message(str(e))}")
        return []


def extract_sample_as_json(table_info: dict, sample_count: int, workspace_name: str) -> dict:
    """
    Extract N sample records from a table and convert to JSON.
    
    Returns dict with sample_data (JSON string) or error.
    Thread-safe for parallel execution.
    """
    full_path = table_info["full_path"]
    
    try:
        # Use TABLESAMPLE to get N rows
        df = spark.sql(f"SELECT * FROM {full_path} TABLESAMPLE ({sample_count} ROWS)")
        
        # Convert to JSON array
        json_rows = df.toJSON().collect()
        sample_json = json.dumps(json_rows)
        
        return {
            "success": True,
            "workspace_name": workspace_name,
            "catalog_name": table_info["catalog"],
            "schema_name": table_info["schema"],
            "table_name": table_info["table"],
            "sample_data": sample_json,
            "row_count": len(json_rows)
        }
        
    except Exception as e:
        return {
            "success": False,
            "workspace_name": workspace_name,
            "catalog_name": table_info["catalog"],
            "schema_name": table_info["schema"],
            "table_name": table_info["table"],
            "error": clean_error_message(str(e)),
            "sample_data": None,
            "row_count": 0
        }

# COMMAND ----------

def write_batch_to_target(results: list, target_table: dict, load_timestamp: datetime) -> int:
    """
    Write a batch of results to the target table using MERGE.
    
    Args:
        results: List of sample results to write
        target_table: Parsed target table info
        load_timestamp: Timestamp for this load batch
        
    Returns:
        Number of rows written
    """
    if not results:
        return 0
    
    # Prepare data with load timestamp (includes both successful and failed extractions)
    rows = []
    for r in results:
        rows.append({
            "workspace_name": r["workspace_name"],
            "catalog_name": r["catalog_name"],
            "schema_name": r["schema_name"],
            "table_name": r["table_name"],
            "sample_data": r.get("sample_data"),  # NULL for failed extractions
            "error_msg": r.get("error"),           # NULL for successful extractions
            "_load_timestamp": load_timestamp
        })
    
    df_batch = spark.createDataFrame(rows, SAMPLE_SCHEMA)
    
    try:
        # Check if target table exists
        if spark.catalog.tableExists(target_table['full_name']):
            # Build merge condition
            merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in MERGE_KEYS])
            
            # Perform MERGE
            delta_table = DeltaTable.forName(spark, target_table['full_name'])
            delta_table.alias("target").merge(
                df_batch.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            # Target table doesn't exist, create it
            logger.info(f"Target table doesn't exist. Creating {target_table['full_name']}")
            df_batch.write.format("delta").saveAsTable(target_table['full_name'])
        
        return len(rows)
    except Exception as e:
        logger.error(f"Failed to write batch: {clean_error_message(str(e))}")
        raise


def run_housekeeping(target_table: dict, retention_days: int) -> int:
    """
    Delete records older than retention period.
    
    Args:
        target_table: Parsed target table info
        retention_days: Number of days to retain data
        
    Returns:
        Number of rows deleted
    """
    if retention_days <= 0:
        logger.info("Housekeeping skipped (retention_days <= 0)")
        return 0
    
    try:
        if not spark.catalog.tableExists(target_table['full_name']):
            logger.info("Target table doesn't exist, skipping housekeeping")
            return 0
        
        cutoff_date = datetime.now() - timedelta(days=retention_days)
        cutoff_str = cutoff_date.strftime("%Y-%m-%d %H:%M:%S")
        
        # Count rows to be deleted
        count_before = spark.table(target_table['full_name']).count()
        
        # Delete old records
        delta_table = DeltaTable.forName(spark, target_table['full_name'])
        delta_table.delete(f"_load_timestamp < '{cutoff_str}'")
        
        count_after = spark.table(target_table['full_name']).count()
        deleted = count_before - count_after
        
        if deleted > 0:
            logger.info(f"Housekeeping: Deleted {deleted} records older than {retention_days} days")
        
        return deleted
    except Exception as e:
        logger.warning(f"Housekeeping failed: {clean_error_message(str(e))}")
        return 0

# COMMAND ----------

def extract_and_write_incremental(
    tables: list,
    sample_count: int,
    workspace_name: str,
    max_workers: int,
    batch_size: int,
    target_table: dict
) -> tuple:
    """
    Extract samples from tables in parallel and write incrementally every batch_size tables.
    
    Returns tuple of (total_written, successful_count, failed_count, batches_written)
    """
    collector = ThreadSafeCollector()
    total = len(tables)
    total_written = 0
    batches_written = 0
    load_timestamp = datetime.now()
    
    def process_table(table_info):
        result = extract_sample_as_json(table_info, sample_count, workspace_name)
        count = collector.add_result(result)
        
        # Log progress every 100 tables
        if count % 100 == 0:
            logger.info(f"Progress: {count}/{total} tables processed")
        
        return result
    
    logger.info(f"Starting incremental extraction: {total} tables, batch size {batch_size}, {max_workers} workers")
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_table = {
            executor.submit(process_table, table_info): table_info 
            for table_info in tables
        }
        
        # Process results as they complete
        for future in as_completed(future_to_table):
            try:
                future.result()  # Result already added to collector
            except Exception as e:
                logger.debug(f"Extraction error: {clean_error_message(str(e))}")
            
            # Check if we should write a batch
            successful, failed, processed = collector.get_counts()
            pending_results = len(collector.results)
            
            if pending_results >= batch_size:
                # Get and clear results atomically
                batch_results = collector.get_and_clear_results()
                if batch_results:
                    try:
                        written = write_batch_to_target(batch_results, target_table, load_timestamp)
                        total_written += written
                        batches_written += 1
                        logger.info(f"Batch {batches_written}: Wrote {written} rows (total: {total_written})")
                    except Exception as e:
                        logger.error(f"Batch write failed: {clean_error_message(str(e))}")
    
    # Write any remaining results
    remaining_results = collector.get_and_clear_results()
    if remaining_results:
        try:
            written = write_batch_to_target(remaining_results, target_table, load_timestamp)
            total_written += written
            batches_written += 1
            logger.info(f"Final batch {batches_written}: Wrote {written} rows (total: {total_written})")
        except Exception as e:
            logger.error(f"Final batch write failed: {clean_error_message(str(e))}")
    
    successful, failed, processed = collector.get_counts()
    return total_written, successful, failed, batches_written

# COMMAND ----------

# Get parameters
sample_count = int(dbutils.widgets.get("sample_count").strip())
target_table = parse_target_table(dbutils.widgets.get("target_table"))
workspace_name = dbutils.widgets.get("workspace_name").strip()
max_workers = int(dbutils.widgets.get("max_workers").strip())
batch_size = int(dbutils.widgets.get("batch_size").strip())
retention_days = int(dbutils.widgets.get("retention_days").strip())

logger.info(f"Workspace: {workspace_name}")
logger.info(f"Sample count per table: {sample_count}")
logger.info(f"Target table: {target_table['full_name']}")
logger.info(f"Max parallel workers: {max_workers}")
logger.info(f"Batch size: {batch_size}")
logger.info(f"Retention days: {retention_days}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Housekeeping - Cleanup Old Data

# COMMAND ----------

# Set catalog and schema for target operations
spark.sql(f"USE CATALOG {target_table['catalog']}")
spark.sql(f"USE SCHEMA {target_table['schema']}")

# Run housekeeping to delete old data
housekeeping_deleted = run_housekeeping(target_table, retention_days)
logger.info(f"Housekeeping completed: {housekeeping_deleted} old records deleted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Discover Tables

# COMMAND ----------

# Discover all accessible tables
tables = discover_tables()

if not tables:
    error_msg = "No accessible tables found in Unity Catalog"
    logger.error(error_msg)
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "workspace": workspace_name,
        "target": target_table["full_name"],
        "error": error_msg
    }))

logger.info(f"Discovered {len(tables)} tables to sample")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract Samples with Incremental Writes

# COMMAND ----------

# Extract samples and write incrementally
start_time = datetime.now()

total_written, successful, failed, batches_written = extract_and_write_incremental(
    tables=tables,
    sample_count=sample_count,
    workspace_name=workspace_name,
    max_workers=max_workers,
    batch_size=batch_size,
    target_table=target_table
)

extraction_duration = (datetime.now() - start_time).total_seconds()
logger.info(f"Extraction complete in {extraction_duration:.1f}s: {successful} successful, {failed} failed, {batches_written} batches written")

# COMMAND ----------

# Check if any samples were written
if total_written == 0:
    error_msg = "No samples could be extracted from any table"
    logger.error(error_msg)
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "workspace": workspace_name,
        "target": target_table["full_name"],
        "error": error_msg,
        "tables_attempted": len(tables),
        "tables_failed": failed
    }))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Preview

# COMMAND ----------

# Show recent sample data (including error_msg for failed extractions)
display(
    spark.table(target_table['full_name'])
    .filter(col("workspace_name") == workspace_name)
    .select("workspace_name", "catalog_name", "schema_name", "table_name", "error_msg", "_load_timestamp")
    .orderBy(col("_load_timestamp").desc())
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

# Get final count
target_count = spark.table(target_table['full_name']).count()

# Final summary
summary = {
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
    "workspace_name": workspace_name,
    "target_table": target_table["full_name"],
    "sample_count_per_table": sample_count,
    "max_workers": max_workers,
    "batch_size": batch_size,
    "retention_days": retention_days,
    "tables_discovered": len(tables),
    "tables_sampled": successful,
    "tables_failed": failed,
    "rows_written": total_written,
    "batches_written": batches_written,
    "housekeeping_deleted": housekeeping_deleted,
    "extraction_duration_seconds": round(extraction_duration, 1),
    "total_rows_in_target": target_count
}

print(json.dumps(summary, indent=2))

# COMMAND ----------

# Exit with status
dbutils.notebook.exit(json.dumps(summary))
