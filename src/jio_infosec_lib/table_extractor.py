"""
Table Sample Data Extraction Module

Extracts N sample records from all accessible tables across Unity Catalogs
and consolidates into a single target table with JSON-formatted sample data.
"""

import gc
import json
import time
import uuid
from datetime import date, datetime
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor, as_completed
from delta.tables import DeltaTable

from .utils import (
    ThreadSafeCollector,
    clean_error_message,
    setup_logging,
    run_housekeeping,
    parse_target_table,
    validate_table_name,
    validate_workspace_name,
    validate_extraction_params,
    ValidationError,
    log_job_metrics,
    log_job_errors,
    TABLE_SAMPLE_SCHEMA,
    TABLE_MERGE_KEYS,
    TABLE_CONFIG_SCHEMA,
    TABLE_CONFIG_MERGE_KEYS,
    EXCLUDED_SCHEMAS,
    EXCLUDED_CATALOG_PREFIXES,
)


# =============================================================================
# CONSTANTS
# =============================================================================

RETRYABLE_ERROR_PATTERNS = (
    "timeout", "connection", "unavailable", "throttl",
    "rate limit", "temporary", "try again", "503", "504"
)


# =============================================================================
# JSON SERIALIZATION HELPERS
# =============================================================================

def json_serializer(obj):
    """
    Custom JSON serializer for objects not serializable by default.
    Handles Decimal, datetime, date, and bytes objects.
    
    Args:
        obj: Object to serialize
        
    Returns:
        JSON-serializable representation of obj
        
    Raises:
        TypeError: If object type is not supported
    """
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.decode('utf-8', errors='ignore')
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


# =============================================================================
# RETRY LOGIC
# =============================================================================

def extract_with_retry(
    spark,
    table_info: dict,
    sample_count: int,
    workspace_name: str,
    logger,
    max_retries: int = 2,
    retry_delay: float = 1.0
) -> dict:
    """
    Extract sample with retry logic for transient failures.
    
    Args:
        spark: SparkSession
        table_info: Table info dict
        sample_count: Number of samples
        workspace_name: Workspace identifier
        logger: Logger instance
        max_retries: Maximum retry attempts (default: 2)
        retry_delay: Delay between retries in seconds (default: 1.0)
        
    Returns:
        Result dict from extract_sample_as_json
    """
    last_error = None
    
    for attempt in range(max_retries + 1):
        result = extract_sample_as_json(spark, table_info, sample_count, workspace_name, logger)
        
        if result.get("success"):
            if attempt > 0:
                logger.debug(f"Table {table_info['full_path']} succeeded on retry {attempt}")
            return result
        
        last_error = result.get("error", "Unknown error")
        
        # Check if error is retryable (transient errors)
        last_error_lower = last_error.lower()
        is_retryable = any(err in last_error_lower for err in RETRYABLE_ERROR_PATTERNS)
        
        if not is_retryable or attempt >= max_retries:
            # Non-retryable error or max retries reached
            if attempt > 0:
                result["error"] = f"{last_error} (after {attempt + 1} attempts)"
            return result
        
        # Wait before retry
        logger.debug(f"Retrying {table_info['full_path']} (attempt {attempt + 2}/{max_retries + 1}): {last_error}")
        time.sleep(retry_delay * (attempt + 1))  # Exponential backoff
    
    return result


def should_exclude_table(catalog: str, schema: str, table: str) -> bool:
    """
    Check if a table should be excluded from sampling.
    
    Args:
        catalog: Catalog name
        schema: Schema name
        table: Table name
        
    Returns:
        True if table should be excluded
    """
    catalog_lower = catalog.lower()
    schema_lower = schema.lower()
    
    if catalog_lower.startswith(EXCLUDED_CATALOG_PREFIXES):
        return True
    if schema_lower in EXCLUDED_SCHEMAS:
        return True
    if table.startswith('_'):
        return True
    
    return False


def get_latest_partition_filter(spark, table_info: dict, logger) -> str:
    """
    For Delta partitioned tables, return a WHERE clause for the latest partition.
    
    Args:
        spark: SparkSession
        table_info: Table info dict with format information
        logger: Logger instance
        
    Returns:
        WHERE clause string for latest partition, or empty string if not applicable
    """
    from pyspark.sql.functions import col, max as spark_max
    
    # Only process Delta tables
    table_format = table_info.get("format", "").upper()
    if table_format != "DELTA":
        return ""
    
    full_name = f"{table_info['catalog']}.{table_info['schema']}.{table_info['table']}"
    
    try:
        # Get partition columns
        partition_cols = [
            c.name for c in spark.catalog.listColumns(full_name) 
            if c.isPartition
        ]
        
        if not partition_cols:
            return ""
        
        # Get latest partition values
        df = spark.read.format("delta").table(full_name)
        collected_agg = df.agg(*[spark_max(col(c)).alias(c) for c in partition_cols]).collect()
        latest_row = collected_agg[0]
        
        # Build WHERE clause with proper escaping
        conditions = []
        for c in partition_cols:
            val = latest_row[c]
            if val is None:
                conditions.append(f"`{c}` IS NULL")
            elif isinstance(val, str):
                escaped_val = str(val).replace("'", "''")
                conditions.append(f"`{c}` = '{escaped_val}'")
            elif isinstance(val, (date, datetime)):
                val_str = val.strftime("%Y-%m-%d") if isinstance(val, date) else val.strftime("%Y-%m-%d %H:%M:%S")
                conditions.append(f"`{c}` = '{val_str}'")
            else:
                conditions.append(f"`{c}` = {val}")
        
        partition_filter = " AND ".join(conditions)
        logger.debug(f"Table {full_name}: Using partition filter: {partition_filter}")
        return partition_filter
        
    except Exception as e:
        # If partition detection fails, fall back to no filter
        logger.debug(f"Could not get partition info for {full_name}: {clean_error_message(str(e))}")
        return ""


def discover_tables(spark, logger) -> list:
    """
    Discover all accessible tables in Unity Catalog.
    
    Args:
        spark: SparkSession
        logger: Logger instance
        
    Returns:
        List of table info dicts with format and last_altered information
    """
    query = """
        SELECT 
            table_catalog,
            table_schema,
            table_name,
            table_type,
            data_source_format,
            last_altered
        FROM system.information_schema.tables
        WHERE table_type IN ('MANAGED', 'EXTERNAL')
        ORDER BY table_catalog, table_schema, table_name
    """
    
    try:
        tables_df = spark.sql(query)
        tables = []
        
        collected_rows = tables_df.collect()
        for row in collected_rows:
            catalog = row['table_catalog']
            schema = row['table_schema']
            table = row['table_name']
            data_format = row['data_source_format'] or ''
            last_altered = row['last_altered']
            
            if not should_exclude_table(catalog, schema, table):
                tables.append({
                    "catalog": catalog,
                    "schema": schema,
                    "table": table,
                    "full_path": f"`{catalog}`.`{schema}`.`{table}`",
                    "format": data_format,
                    "last_altered": last_altered
                })
        
        return tables
    except Exception as e:
        logger.error(f"Failed to discover tables: {clean_error_message(str(e))}")
        return []


def load_config_state(spark, config_table: str, logger) -> dict:
    """
    Load existing config state from the config table.
    
    Args:
        spark: SparkSession
        config_table: Full config table name (catalog.schema.table)
        logger: Logger instance
        
    Returns:
        Dict mapping (catalog, schema, table) -> last_altered timestamp
        Returns empty dict if config table doesn't exist (first run)
    """
    try:
        if not spark.catalog.tableExists(config_table):
            logger.info(f"Config table {config_table} doesn't exist - first run, will process all tables")
            return {}
        
        # Optimized: Use collectAsMap instead of collect + loop
        state_pairs = (spark.table(config_table)
            .select("catalog_name", "schema_name", "table_name", "last_altered")
            .rdd
            .map(lambda r: ((r.catalog_name, r.schema_name, r.table_name), r.last_altered))
            .collectAsMap())
        
        state = dict(state_pairs)
        logger.info(f"Loaded config state for {len(state)} tables")
        return state
        
    except Exception as e:
        logger.warning(f"Failed to load config state: {clean_error_message(str(e))} - will process all tables")
        return {}


def load_target_state(spark, target_table: dict, logger) -> dict:
    """
    Load error_msg and sample_data from target table for incremental retry logic.
    """
    try:
        if not spark.catalog.tableExists(target_table["full_name"]):
            return {}
        
        # Optimized: Use map + collectAsMap
        state_pairs = (spark.table(target_table["full_name"])
            .select("catalog_name", "schema_name", "table_name", "error_msg", "sample_data")
            .rdd
            .map(lambda r: (
                (r.catalog_name, r.schema_name, r.table_name),
                {"error_msg": r.error_msg, "sample_data": r.sample_data}
            ))
            .collectAsMap())
        
        return dict(state_pairs)
    except Exception as e:
        logger.warning(f"Failed to load target state: {clean_error_message(str(e))}")
        return {}


def _is_sample_empty(sample_data) -> bool:
    """Check if sample_data is null, empty, or JSON empty array."""
    if sample_data is None:
        return True
    s = str(sample_data).strip()
    return s in ("", "[]", "null")


def get_changed_tables(tables: list, config_state: dict, target_state: dict, logger) -> list:
    """
    Filter tables to those that need processing.
    Includes: new, altered, previous error, or empty sample.
    """
    if not config_state:
        logger.info("No previous config state - processing all tables")
        return tables

    changed = []
    for table in tables:
        key = (table["catalog"], table["schema"], table["table"])
        stored_last_altered = config_state.get(key)
        current_last_altered = table.get("last_altered")

        if stored_last_altered is None:
            changed.append(table)
        elif current_last_altered is not None and current_last_altered > stored_last_altered:
            changed.append(table)
        else:
            tgt = target_state.get(key)
            if tgt and (tgt.get("error_msg") is not None or _is_sample_empty(tgt.get("sample_data"))):
                changed.append(table)

    logger.info(f"Found {len(changed)} changed tables out of {len(tables)} total")
    return changed


def update_config_table(spark, processed_tables: list, config_table: str, logger) -> int:
    """
    Update config table with processed tables' last_altered timestamps.
    
    Args:
        spark: SparkSession
        processed_tables: List of table info dicts that were processed
        config_table: Full config table name
        logger: Logger instance
        
    Returns:
        Number of config records updated
    """
    if not processed_tables:
        return 0
    
    load_timestamp = datetime.now()
    rows = []
    
    for table in processed_tables:
        rows.append({
            "catalog_name": table['catalog'],
            "schema_name": table['schema'],
            "table_name": table['table'],
            "last_altered": table.get('last_altered'),
            "last_processed": load_timestamp,
            "_load_timestamp": load_timestamp
        })
    
    df_config = spark.createDataFrame(rows, TABLE_CONFIG_SCHEMA)
    config_parsed = parse_target_table(config_table)
    
    try:
        # Ensure catalog and schema exist
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {config_parsed['catalog']}")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config_parsed['catalog']}.{config_parsed['schema']}")
        
        if spark.catalog.tableExists(config_table):
            # Merge into existing config table
            merge_condition = " AND ".join([
                f"target.{key} = source.{key}" for key in TABLE_CONFIG_MERGE_KEYS
            ])
            
            delta_table = DeltaTable.forName(spark, config_table)
            delta_table.alias("target").merge(
                df_config.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            # Create new config table
            logger.info(f"Creating config table: {config_table}")
            df_config.write.format("delta").saveAsTable(config_table)
        
        logger.info(f"Updated config table with {len(rows)} entries")
        return len(rows)
        
    except Exception as e:
        logger.error(f"Failed to update config table: {clean_error_message(str(e))}")
        raise


def extract_sample_as_json(spark, table_info: dict, sample_count: int, workspace_name: str, logger, max_scan_rows: int = 10000) -> dict:
    """
    Extract N sample records from a table and convert to JSON.
    
    For Delta partitioned tables, samples from the latest partition only.
    For other tables, limits to max_scan_rows then samples.
    
    Args:
        spark: SparkSession
        table_info: Table info dict with format information
        sample_count: Number of rows to sample
        workspace_name: Workspace identifier
        logger: Logger instance
        max_scan_rows: Maximum rows to scan before sampling (default: 10000)
        
    Returns:
        Result dict with sample_data or error
    """
    full_path = table_info["full_path"]
    logger.info(f"Processing table: {full_path}")
    
    try:
        # Check if Delta table with partitions - sample from latest partition
        partition_filter = get_latest_partition_filter(spark, table_info, logger)
        
        if partition_filter:
            # Delta with partitions - use CTE for partition pruning
            df = spark.sql(f"""
                WITH partitioned_data AS (
                    SELECT * FROM {full_path}
                    WHERE {partition_filter}
                )
                SELECT * FROM partitioned_data
                TABLESAMPLE (0.1 PERCENT)
                LIMIT {sample_count}
            """)
        else:
            # Non-partitioned or non-Delta - use TABLESAMPLE then limit
            df = spark.sql(f"""
                SELECT * FROM {full_path}
                TABLESAMPLE (0.1 PERCENT)
                LIMIT {sample_count}
            """)
        
        row_dicts = [row.asDict(recursive=True) for row in df.collect()]
        sample_json = json.dumps(row_dicts, default=json_serializer)
        row_count = len(row_dicts)
        
        # Release memory from collected data
        del row_dicts
        gc.collect()
        
        return {
            "success": True,
            "workspace_name": workspace_name,
            "catalog_name": table_info["catalog"],
            "schema_name": table_info["schema"],
            "table_name": table_info["table"],
            "sample_data": sample_json,
            "row_count": row_count,
            "last_altered": table_info.get("last_altered")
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
            "row_count": 0,
            "last_altered": table_info.get("last_altered")
        }


def write_batch_to_target(spark, results: list, target_table: dict, load_timestamp: datetime, logger) -> int:
    """
    Write a batch of results to the target table using MERGE.
    
    Args:
        spark: SparkSession
        results: List of sample results
        target_table: Parsed target table info
        load_timestamp: Timestamp for this batch
        logger: Logger instance
        
    Returns:
        Number of rows written
    """
    if not results:
        return 0
    
    # Calculate batch metrics for monitoring
    batch_json_size = sum(len(str(r.get('sample_data', ''))) for r in results)
    logger.info(f"Batch stats: {len(results)} rows, {batch_json_size/1024/1024:.2f} MB")
    
    if batch_json_size > 50 * 1024 * 1024:  # 50MB
        logger.warning(f"Large batch detected: {batch_json_size/1024/1024:.2f} MB - consider reducing batch_size")
    
    rows = []
    for r in results:
        rows.append({
            "workspace_name": r["workspace_name"],
            "catalog_name": r["catalog_name"],
            "schema_name": r["schema_name"],
            "table_name": r["table_name"],
            "sample_data": r.get("sample_data"),
            "error_msg": r.get("error"),
            "_load_timestamp": load_timestamp
        })
    
    df_batch = spark.createDataFrame(rows, TABLE_SAMPLE_SCHEMA)
    
    # CRITICAL: Cache source DataFrame before merge
    df_batch = df_batch.cache()
    df_batch.count()  # Force materialization
    
    try:
        if spark.catalog.tableExists(target_table['full_name']):
            merge_condition = " AND ".join(f"target.{key} = source.{key}" for key in TABLE_MERGE_KEYS)
            
            delta_table = DeltaTable.forName(spark, target_table['full_name'])
            
            # Conditional merge: only update/insert if source has no error
            # This keeps the latest successful (non-error) entry per table
            delta_table.alias("target").merge(
                df_batch.alias("source"),
                merge_condition
            ).whenMatchedUpdate(
                # Only update if source has no error (success replaces error or older success)
                condition="source.error_msg IS NULL",
                set={
                    "workspace_name": "source.workspace_name",
                    "catalog_name": "source.catalog_name",
                    "schema_name": "source.schema_name",
                    "table_name": "source.table_name",
                    "sample_data": "source.sample_data",
                    "error_msg": "source.error_msg",
                    "_load_timestamp": "source._load_timestamp"
                }
            ).whenNotMatchedInsert(
                # Only insert if source has no error, OR if it's a new table (even with error)
                # This ensures we track tables even if first attempt fails
                values={
                    "workspace_name": "source.workspace_name",
                    "catalog_name": "source.catalog_name",
                    "schema_name": "source.schema_name",
                    "table_name": "source.table_name",
                    "sample_data": "source.sample_data",
                    "error_msg": "source.error_msg",
                    "_load_timestamp": "source._load_timestamp"
                }
            ).execute()
        else:
            logger.info(f"Target table doesn't exist. Creating {target_table['full_name']}")
            df_batch.write.format("delta").saveAsTable(target_table['full_name'])
        
        return len(rows)
    except Exception as e:
        logger.error(f"Failed to write batch: {clean_error_message(str(e))}")
        raise
    finally:
        # CRITICAL: Clean up cached DataFrame
        df_batch.unpersist()


def extract_and_write_incremental(
    spark,
    tables: list,
    sample_count: int,
    workspace_name: str,
    max_workers: int,
    batch_size: int,
    target_table: dict,
    config_table: str = "",
    logger = None
) -> tuple:
    """
    Extract samples from tables in parallel and write incrementally.
    
    Args:
        spark: SparkSession
        tables: List of table info dicts
        sample_count: Samples per table
        workspace_name: Workspace identifier
        max_workers: Parallel workers
        batch_size: Rows per batch write
        target_table: Target table info
        logger: Logger instance
        
    Returns:
        Tuple of (total_written, successful, failed, batches_written, failed_results)
    """
    collector = ThreadSafeCollector()
    total = len(tables)
    total_written = 0
    batches_written = 0
    failed_results = []
    load_timestamp = datetime.now()

    def add_failed_from_batch(batch):
        for r in batch:
            if not r.get("success"):
                failed_results.append(r)

    def process_table(table_info):
        # Use retry logic for transient failures
        result = extract_with_retry(spark, table_info, sample_count, workspace_name, logger)
        count = collector.add_result(result)
        
        if count % 100 == 0:
            logger.info(f"Progress: {count}/{total} tables processed")
        
        return result
    
    logger.info(f"Starting incremental extraction: {total} tables, batch size {batch_size}, {max_workers} workers (with retry)")
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_table = {
            executor.submit(process_table, table_info): table_info 
            for table_info in tables
        }
        
        for future in as_completed(future_to_table):
            try:
                future.result()
            except Exception as e:
                logger.debug(f"Extraction error: {clean_error_message(str(e))}")
            
            successful, failed, processed = collector.get_counts()
            pending_results = len(collector.results)
            
            if pending_results >= batch_size:
                batch_results = collector.get_and_clear_results()
                if batch_results:
                    add_failed_from_batch(batch_results)
                    try:
                        written = write_batch_to_target(spark, batch_results, target_table, load_timestamp, logger)
                        total_written += written
                        batches_written += 1
                        logger.info(f"Batch {batches_written}: Wrote {written} rows (total: {total_written})")
                        
                        # Update config table for successful extractions in this batch
                        if config_table:
                            successful_tables = [r for r in batch_results if r.get("success")]
                            if successful_tables:
                                try:
                                    config_updates = [
                                        {
                                            "catalog": r["catalog_name"],
                                            "schema": r["schema_name"],
                                            "table": r["table_name"],
                                            "last_altered": r.get("last_altered")
                                        }
                                        for r in successful_tables
                                    ]
                                    updated_count = update_config_table(spark, config_updates, config_table, logger)
                                    logger.info(f"Batch {batches_written}: Updated config for {updated_count} successful tables")
                                except Exception as e:
                                    logger.error(f"Config update failed for batch {batches_written}: {clean_error_message(str(e))}")
                    except Exception as e:
                        logger.error(f"Batch write failed: {clean_error_message(str(e))}")

    remaining_results = collector.get_and_clear_results()
    if remaining_results:
        add_failed_from_batch(remaining_results)
        try:
            written = write_batch_to_target(spark, remaining_results, target_table, load_timestamp, logger)
            total_written += written
            batches_written += 1
            logger.info(f"Final batch {batches_written}: Wrote {written} rows (total: {total_written})")
            
            # Update config table for successful extractions in final batch
            if config_table:
                successful_tables = [r for r in remaining_results if r.get("success")]
                if successful_tables:
                    try:
                        config_updates = [
                            {
                                "catalog": r["catalog_name"],
                                "schema": r["schema_name"],
                                "table": r["table_name"],
                                "last_altered": r.get("last_altered")
                            }
                            for r in successful_tables
                        ]
                        updated_count = update_config_table(spark, config_updates, config_table, logger)
                        logger.info(f"Final batch {batches_written}: Updated config for {updated_count} successful tables")
                    except Exception as e:
                        logger.error(f"Config update failed for final batch: {clean_error_message(str(e))}")
        except Exception as e:
            logger.error(f"Final batch write failed: {clean_error_message(str(e))}")

    successful, failed, processed = collector.get_counts()
    return total_written, successful, failed, batches_written, failed_results


def run_table_extraction(
    spark,
    dbutils,
    target_table: str,
    workspace_name: str,
    config_table: str = "",
    sample_count: int = 10,
    max_workers: int = 10,
    batch_size: int = 1000,
    retention_days: int = 90
) -> dict:
    """
    Main entry point for table sample extraction with incremental processing.
    
    Args:
        spark: SparkSession
        dbutils: Databricks utilities
        target_table: Target table name (catalog.schema.table)
        workspace_name: Workspace identifier
        config_table: Config table for incremental tracking (optional, empty = full load)
        sample_count: Samples per table (default: 10)
        max_workers: Parallel workers (default: 10)
        batch_size: Batch size for writes (default: 1000)
        retention_days: Data retention period (default: 90)
        
    Returns:
        Summary dict with extraction results
        
    Raises:
        ValidationError: If input parameters are invalid
    """
    logger = setup_logging("table_extractor")
    
    # Validate inputs
    try:
        target_table = validate_table_name(target_table, "target_table")
        workspace_name = validate_workspace_name(workspace_name)
        if config_table:
            config_table = validate_table_name(config_table, "config_table")
        
        validated = validate_extraction_params(sample_count, max_workers, batch_size, retention_days)
        sample_count = validated["sample_count"]
        max_workers = validated["max_workers"]
        batch_size = validated["batch_size"]
        retention_days = validated["retention_days"]
        
    except ValidationError as e:
        logger.error(f"Validation error: {str(e)}")
        return {
            "status": "FAILED",
            "error": f"Input validation failed: {str(e)}",
            "workspace": workspace_name if workspace_name else "unknown"
        }
    
    target = parse_target_table(target_table)
    
    logger.info(f"Workspace: {workspace_name}")
    logger.info(f"Target table: {target['full_name']}")
    logger.info(f"Config table: {config_table or 'None (full load)'}")
    logger.info(f"Sample count: {sample_count}")
    logger.info(f"Max workers: {max_workers}")
    logger.info(f"Batch size: {batch_size}")
    logger.info(f"Retention days: {retention_days}")
    
    # Set catalog and schema
    spark.sql(f"USE CATALOG {target['catalog']}")
    spark.sql(f"USE SCHEMA {target['schema']}")
    
    # Apply Delta merge optimizations
    spark.conf.set("spark.databricks.delta.merge.enableLowShuffle", "true")
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    logger.info("Applied Delta merge optimizations")
    
    # Housekeeping
    housekeeping_deleted = run_housekeeping(spark, target, retention_days, logger)
    
    # Discover all tables
    all_tables = discover_tables(spark, logger)
    
    if not all_tables:
        logger.info("No accessible tables found in Unity Catalog - nothing to process")
        job_id = str(uuid.uuid4())
        end_time = datetime.now()
        log_job_metrics(spark, {
            "job_id": job_id,
            "job_type": "table_extraction",
            "workspace_name": workspace_name,
            "status": "SUCCESS",
            "start_time": end_time,
            "end_time": end_time,
            "duration_seconds": 0,
            "items_discovered": 0,
            "items_processed": 0,
            "items_successful": 0,
            "items_failed": 0,
            "rows_written": 0,
            "error_message": None,
            "parameters": {
                "sample_count": sample_count,
                "max_workers": max_workers,
                "batch_size": batch_size,
                "retention_days": retention_days,
            },
        }, logger)
        return {
            "status": "SUCCESS",
            "timestamp": datetime.now().isoformat(),
            "workspace_name": workspace_name,
            "target_table": target["full_name"],
            "message": "No tables found to process",
            "tables_discovered": 0,
            "tables_sampled": 0,
            "tables_failed": 0,
            "rows_written": 0,
            "housekeeping_deleted": housekeeping_deleted
        }
    
    logger.info(f"Discovered {len(all_tables)} total tables")
    
    # Incremental processing: filter to changed tables only
    config_state = {}
    target_state = {}
    if config_table:
        config_state = load_config_state(spark, config_table, logger)
        target_state = load_target_state(spark, target, logger)
        tables_to_process = get_changed_tables(all_tables, config_state, target_state, logger)
    else:
        tables_to_process = all_tables
        logger.info("No config table specified - processing all tables (full load)")
    
    # Check if any tables need processing
    if not tables_to_process:
        logger.info("No tables have changed since last run - skipping extraction")
        job_id = str(uuid.uuid4())
        end_time = datetime.now()
        log_job_metrics(spark, {
            "job_id": job_id,
            "job_type": "table_extraction",
            "workspace_name": workspace_name,
            "status": "SUCCESS",
            "start_time": end_time,
            "end_time": end_time,
            "duration_seconds": 0,
            "items_discovered": len(all_tables),
            "items_processed": 0,
            "items_successful": 0,
            "items_failed": 0,
            "rows_written": 0,
            "error_message": None,
            "parameters": {
                "sample_count": sample_count,
                "max_workers": max_workers,
                "batch_size": batch_size,
                "retention_days": retention_days,
            },
        }, logger)
        return {
            "status": "SUCCESS",
            "timestamp": datetime.now().isoformat(),
            "workspace_name": workspace_name,
            "target_table": target["full_name"],
            "message": "No tables changed since last run",
            "tables_discovered": len(all_tables),
            "tables_changed": 0,
            "tables_sampled": 0,
            "tables_failed": 0,
            "rows_written": 0,
            "housekeeping_deleted": housekeeping_deleted
        }
    
    logger.info(f"Processing {len(tables_to_process)} changed tables")
    
    # Extract samples
    start_time = datetime.now()
    
    total_written, successful, failed, batches_written, failed_results = extract_and_write_incremental(
        spark=spark,
        tables=tables_to_process,
        sample_count=sample_count,
        workspace_name=workspace_name,
        max_workers=max_workers,
        batch_size=batch_size,
        target_table=target,
        config_table=config_table,
        logger=logger
    )

    end_time = datetime.now()
    extraction_duration = (end_time - start_time).total_seconds()
    job_id = str(uuid.uuid4())

    # Log metrics and errors to Delta tables
    job_status = "FAILED" if total_written == 0 else "SUCCESS"
    log_job_metrics(spark, {
        "job_id": job_id,
        "job_type": "table_extraction",
        "workspace_name": workspace_name,
        "status": job_status,
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": extraction_duration,
        "items_discovered": len(all_tables),
        "items_processed": len(tables_to_process),
        "items_successful": successful,
        "items_failed": failed,
        "rows_written": total_written,
        "error_message": "No samples could be extracted from any table" if total_written == 0 else None,
        "parameters": {
            "sample_count": sample_count,
            "max_workers": max_workers,
            "batch_size": batch_size,
            "retention_days": retention_days,
        },
    }, logger)
    if failed_results:
        log_job_errors(spark, [
            {
                "job_id": job_id,
                "job_type": "table_extraction",
                "workspace_name": r["workspace_name"],
                "item_type": "table",
                "catalog_name": r.get("catalog_name"),
                "schema_name": r.get("schema_name"),
                "item_name": r.get("table_name"),
                "error_message": r.get("error"),
            }
            for r in failed_results
        ], logger)
    
    # Config table updates now happen incrementally per batch (no final update needed)
    
    if total_written == 0:
        # Determine if this is a real failure or just nothing to do
        if successful == 0 and failed > 0:
            # All tables failed - this IS an error
            return {
                "status": "FAILED",
                "workspace": workspace_name,
                "target": target["full_name"],
                "error": f"All {failed} table(s) failed extraction",
                "tables_discovered": len(all_tables),
                "tables_changed": len(tables_to_process),
                "tables_attempted": len(tables_to_process),
                "tables_failed": failed
            }
        else:
            # No tables to process or all already processed - SUCCESS
            return {
                "status": "SUCCESS",
                "timestamp": datetime.now().isoformat(),
                "workspace_name": workspace_name,
                "target_table": target["full_name"],
                "message": "No new samples to extract - all tables up to date",
                "tables_discovered": len(all_tables),
                "tables_changed": len(tables_to_process),
                "tables_sampled": successful,
                "tables_failed": failed,
                "rows_written": 0,
                "batches_written": batches_written,
                "housekeeping_deleted": housekeeping_deleted,
                "extraction_duration_seconds": round(extraction_duration, 1)
            }
    
    # Skip expensive count - use approximate from Delta stats instead
    try:
        detail = spark.sql(f"DESCRIBE DETAIL {target['full_name']}").collect()[0]
        target_count = detail.numFiles * 1000  # Rough estimate
        logger.info(f"Target table has ~{target_count} rows (estimated)")
    except Exception:
        target_count = None  # Skip if unavailable
    
    return {
        "status": "SUCCESS",
        "timestamp": datetime.now().isoformat(),
        "workspace_name": workspace_name,
        "target_table": target["full_name"],
        "config_table": config_table or None,
        "sample_count_per_table": sample_count,
        "max_workers": max_workers,
        "batch_size": batch_size,
        "retention_days": retention_days,
        "tables_discovered": len(all_tables),
        "tables_changed": len(tables_to_process),
        "tables_sampled": successful,
        "tables_failed": failed,
        "rows_written": total_written,
        "batches_written": batches_written,
        "housekeeping_deleted": housekeeping_deleted,
        "extraction_duration_seconds": round(extraction_duration, 1),
        "total_rows_in_target": target_count
    }
