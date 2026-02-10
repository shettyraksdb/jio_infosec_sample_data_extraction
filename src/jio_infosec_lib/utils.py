"""
Shared utilities for JIO InfoSec extraction library.
"""

import re
import json
import logging
from threading import Lock
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType, DoubleType


def setup_logging(name: str = __name__) -> logging.Logger:
    """
    Configure and return a logger with suppressed Spark internals.
    
    Args:
        name: Logger name
        
    Returns:
        Configured logger instance
    """
    # Suppress internal logs (py4j, spark internals)
    logging.getLogger("py4j").setLevel(logging.ERROR)
    logging.getLogger("py4j.java_gateway").setLevel(logging.ERROR)
    logging.getLogger("pyspark").setLevel(logging.WARNING)
    
    # Configure application logging
    logging.basicConfig(
        level=logging.INFO, 
        format='%(asctime)s - %(levelname)s - %(message)s'
    )
    
    return logging.getLogger(name)


def clean_error_message(error_msg: str) -> str:
    """
    Remove verbose error details from exception messages.
    
    Args:
        error_msg: Raw error message string
        
    Returns:
        Cleaned error message (max 200 chars)
    """
    if not error_msg:
        return error_msg
    if "JVM stacktrace:" in error_msg:
        error_msg = error_msg.split("JVM stacktrace:")[0].strip()
    error_msg = re.sub(r'\norg\.apache\.spark\.[^\n]*', '', error_msg)
    error_msg = re.sub(r'\s*SQLSTATE:\s*\w+\s*$', '', error_msg)
    return error_msg.strip()[:200]


def parse_target_table(full_table_name: str) -> dict:
    """
    Parse 3-level Unity Catalog namespace: catalog.schema.table
    
    Args:
        full_table_name: Full table name in format catalog.schema.table
        
    Returns:
        Dict with catalog, schema, table, and full_name keys
        
    Raises:
        ValueError: If format is invalid
    """
    parts = full_table_name.strip().split(".")
    if len(parts) != 3:
        raise ValueError(
            f"Invalid target format: '{full_table_name}'. "
            "Expected: catalog.schema.table"
        )
    return {
        "catalog": parts[0].strip(),
        "schema": parts[1].strip(),
        "table": parts[2].strip(),
        "full_name": full_table_name.strip()
    }


class ThreadSafeCollector:
    """
    Thread-safe results collector for parallel processing.
    
    Tracks successful/failed results and provides atomic operations
    for collecting and clearing results.
    """
    
    def __init__(self):
        self.results = []
        self.successful = 0
        self.failed = 0
        self.processed = 0
        self.lock = Lock()
    
    def add_result(self, result: dict) -> int:
        """
        Add a result to the collector.
        
        Args:
            result: Result dict with 'success' key
            
        Returns:
            Total number of processed items
        """
        with self.lock:
            self.results.append(result)
            if result.get("success"):
                self.successful += 1
            else:
                self.failed += 1
            self.processed += 1
            return self.processed
    
    def get_and_clear_results(self) -> list:
        """
        Atomically get all results and clear the collector.
        
        Returns:
            List of collected results
        """
        with self.lock:
            results = self.results.copy()
            self.results = []
            return results
    
    def get_counts(self) -> tuple:
        """
        Get current counts.
        
        Returns:
            Tuple of (successful, failed, processed)
        """
        with self.lock:
            return self.successful, self.failed, self.processed


# =============================================================================
# SCHEMA DEFINITIONS
# =============================================================================

# Schema for table sample data
TABLE_SAMPLE_SCHEMA = StructType([
    StructField("workspace_name", StringType(), False),
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("sample_data", StringType(), True),
    StructField("error_msg", StringType(), True),
    StructField("_load_timestamp", TimestampType(), False)
])

# Schema for volume sample data
VOLUME_SAMPLE_SCHEMA = StructType([
    StructField("workspace_name", StringType(), False),
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("volume_name", StringType(), False),
    StructField("file_path", StringType(), False),
    StructField("file_format", StringType(), True),
    StructField("file_size_bytes", LongType(), True),
    StructField("sample_data", StringType(), True),
    StructField("error_msg", StringType(), True),
    StructField("_load_timestamp", TimestampType(), False)
])

# Schema for extraction config tracking (incremental processing)
TABLE_CONFIG_SCHEMA = StructType([
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("last_altered", TimestampType(), True),
    StructField("last_processed", TimestampType(), False),
    StructField("_load_timestamp", TimestampType(), False)
])

# Schema for job metrics logging (jio_infosec_prod.pii_data_classification)
JOB_METRICS_SCHEMA = StructType([
    StructField("job_id", StringType(), False),
    StructField("job_type", StringType(), False),
    StructField("workspace_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), False),
    StructField("duration_seconds", DoubleType(), True),
    StructField("items_discovered", LongType(), True),
    StructField("items_processed", LongType(), True),
    StructField("items_successful", LongType(), True),
    StructField("items_failed", LongType(), True),
    StructField("rows_written", LongType(), True),
    StructField("error_message", StringType(), True),
    StructField("parameters", StringType(), True),
    StructField("_load_timestamp", TimestampType(), False)
])

# Schema for job errors logging (jio_infosec_prod.pii_data_classification)
JOB_ERRORS_SCHEMA = StructType([
    StructField("job_id", StringType(), False),
    StructField("job_type", StringType(), False),
    StructField("workspace_name", StringType(), False),
    StructField("item_type", StringType(), False),
    StructField("catalog_name", StringType(), True),
    StructField("schema_name", StringType(), True),
    StructField("item_name", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("error_timestamp", TimestampType(), False),
    StructField("_load_timestamp", TimestampType(), False)
])


# =============================================================================
# CONSTANTS
# =============================================================================

# Schemas/catalogs to exclude from discovery
EXCLUDED_SCHEMAS = {
    'information_schema', '__internal__', 'default',
    'pii_data_classification'  # Exclude output schema only
}
EXCLUDED_CATALOG_PREFIXES = ('system', '__', 'jio_enterprise_prod', 'samples', 'jio_infosec_prod')

# Supported file extensions for volume extraction
SUPPORTED_EXTENSIONS = {'.csv', '.json', '.parquet', '.txt', '.tsv'}

# Merge keys for different target tables
# Note: workspace_name excluded to keep only one entry per table across all workspaces
TABLE_MERGE_KEYS = ["catalog_name", "schema_name", "table_name"]
VOLUME_MERGE_KEYS = ["workspace_name", "catalog_name", "schema_name", "volume_name", "file_path"]

# PII table merge key mapping
PII_TABLE_MERGE_KEYS = {
    "pii_tag_column_mapping": ["catalog_name", "schema_name", "table_name", "column_name"],
    "pii_tag_mask_mapping": ["pii_tag", "masking_function", "_source_table"]
}

# Config table merge keys for incremental processing
TABLE_CONFIG_MERGE_KEYS = ["catalog_name", "schema_name", "table_name"]

# Job logging table names (jio_infosec_prod.pii_data_classification)
JOB_METRICS_TABLE = "jio_infosec_prod.pii_data_classification.infosec_job_metrics"
JOB_ERRORS_TABLE = "jio_infosec_prod.pii_data_classification.infosec_job_errors"


# =============================================================================
# INPUT VALIDATION
# =============================================================================

class ValidationError(Exception):
    """Raised when input validation fails."""
    pass


def validate_positive_int(value: int, name: str, min_val: int = 1, max_val: int = None) -> int:
    """
    Validate that a value is a positive integer within bounds.
    
    Args:
        value: The value to validate
        name: Parameter name for error messages
        min_val: Minimum allowed value (default: 1)
        max_val: Maximum allowed value (optional)
        
    Returns:
        The validated value
        
    Raises:
        ValidationError: If validation fails
    """
    if not isinstance(value, int):
        raise ValidationError(f"{name} must be an integer, got {type(value).__name__}")
    if value < min_val:
        raise ValidationError(f"{name} must be at least {min_val}, got {value}")
    if max_val is not None and value > max_val:
        raise ValidationError(f"{name} must be at most {max_val}, got {value}")
    return value


def validate_table_name(table_name: str, name: str = "table_name") -> str:
    """
    Validate a fully qualified table name (catalog.schema.table).
    
    Args:
        table_name: The table name to validate
        name: Parameter name for error messages
        
    Returns:
        The validated and stripped table name
        
    Raises:
        ValidationError: If validation fails
    """
    if not table_name or not isinstance(table_name, str):
        raise ValidationError(f"{name} must be a non-empty string")
    
    table_name = table_name.strip()
    parts = table_name.split(".")
    
    if len(parts) != 3:
        raise ValidationError(
            f"{name} must be in format 'catalog.schema.table', got '{table_name}'"
        )
    
    for i, part in enumerate(parts):
        part = part.strip()
        if not part:
            raise ValidationError(f"{name} has empty component at position {i+1}")
        # Check for invalid characters (basic check)
        if any(c in part for c in [';', '--', '/*', '*/']):
            raise ValidationError(f"{name} contains invalid characters")
    
    return table_name


def validate_workspace_name(workspace_name: str) -> str:
    """
    Validate workspace name.
    
    Args:
        workspace_name: The workspace name to validate
        
    Returns:
        The validated and stripped workspace name
        
    Raises:
        ValidationError: If validation fails
    """
    if not workspace_name or not isinstance(workspace_name, str):
        raise ValidationError("workspace_name must be a non-empty string")
    
    workspace_name = workspace_name.strip()
    if len(workspace_name) > 256:
        raise ValidationError("workspace_name must be 256 characters or less")
    
    return workspace_name


def validate_extraction_params(
    sample_count: int,
    max_workers: int,
    batch_size: int,
    retention_days: int
) -> dict:
    """
    Validate all extraction parameters at once.
    
    Args:
        sample_count: Number of samples per table
        max_workers: Parallel workers
        batch_size: Batch size for writes
        retention_days: Data retention period
        
    Returns:
        Dict of validated parameters
        
    Raises:
        ValidationError: If any validation fails
    """
    return {
        "sample_count": validate_positive_int(sample_count, "sample_count", min_val=1, max_val=1000),
        "max_workers": validate_positive_int(max_workers, "max_workers", min_val=1, max_val=100),
        "batch_size": validate_positive_int(batch_size, "batch_size", min_val=1, max_val=10000),
        "retention_days": validate_positive_int(retention_days, "retention_days", min_val=1, max_val=3650),
    }


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def should_exclude_catalog_schema(catalog: str, schema: str) -> bool:
    """
    Check if a catalog/schema should be excluded from processing.
    
    Args:
        catalog: Catalog name
        schema: Schema name
        
    Returns:
        True if should be excluded
    """
    catalog_lower = catalog.lower()
    schema_lower = schema.lower()
    
    if catalog_lower.startswith(EXCLUDED_CATALOG_PREFIXES):
        return True
    if schema_lower in EXCLUDED_SCHEMAS:
        return True
    return False


def log_job_metrics(spark, metrics: dict, logger) -> bool:
    """
    Write job metrics to Delta table jio_infosec_prod.pii_data_classification.infosec_job_metrics.

    Args:
        spark: SparkSession
        metrics: Dict with keys: job_id, job_type, workspace_name, status, start_time,
            end_time, duration_seconds, items_discovered, items_processed, items_successful,
            items_failed, rows_written, error_message, parameters
        logger: Logger instance

    Returns:
        True if write succeeded
    """
    try:
        load_ts = datetime.now()
        err_msg = metrics.get("error_message")
        if err_msg and isinstance(err_msg, str):
            err_msg = clean_error_message(err_msg)
        row = {
            "job_id": str(metrics["job_id"]),
            "job_type": str(metrics["job_type"]),
            "workspace_name": str(metrics["workspace_name"]),
            "status": str(metrics["status"]),
            "start_time": metrics["start_time"],
            "end_time": metrics["end_time"],
            "duration_seconds": float(metrics["duration_seconds"]) if metrics.get("duration_seconds") is not None else None,
            "items_discovered": metrics.get("items_discovered"),
            "items_processed": metrics.get("items_processed"),
            "items_successful": metrics.get("items_successful"),
            "items_failed": metrics.get("items_failed"),
            "rows_written": metrics.get("rows_written"),
            "error_message": err_msg,
            "parameters": json.dumps(metrics.get("parameters", {})) if metrics.get("parameters") else None,
            "_load_timestamp": load_ts,
        }
        df = spark.createDataFrame([row], JOB_METRICS_SCHEMA)
        parsed = parse_target_table(JOB_METRICS_TABLE)
        try:
            spark.sql(f"CREATE CATALOG IF NOT EXISTS {parsed['catalog']}")
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {parsed['catalog']}.{parsed['schema']}")
        except Exception:
            pass  # Catalog/schema may already exist; proceed with write

        if spark.catalog.tableExists(JOB_METRICS_TABLE):
            df.write.format("delta").mode("append").saveAsTable(JOB_METRICS_TABLE)
        else:
            df.write.format("delta").saveAsTable(JOB_METRICS_TABLE)
        logger.info(f"Logged job metrics to {JOB_METRICS_TABLE}")
        return True
    except Exception as e:
        logger.warning(f"Failed to log job metrics: {clean_error_message(str(e))}")
        return False


def log_job_errors(spark, errors: list, logger, batch_size: int = 5000) -> bool:
    """
    Write job errors to Delta table jio_infosec_prod.pii_data_classification.infosec_job_errors.

    Args:
        spark: SparkSession
        errors: List of dicts with keys: job_id, job_type, workspace_name, item_type,
            catalog_name, schema_name, item_name, error_message
        logger: Logger instance
        batch_size: Max errors per write (default 5000) to avoid memory issues

    Returns:
        True if write succeeded
    """
    if not errors:
        return True
    try:
        load_ts = datetime.now()
        for batch_start in range(0, len(errors), batch_size):
            batch = errors[batch_start : batch_start + batch_size]
            rows = []
            for e in batch:
                err_msg = e.get("error_message")
                if err_msg and isinstance(err_msg, str):
                    err_msg = clean_error_message(err_msg)
                rows.append({
                    "job_id": str(e["job_id"]),
                    "job_type": str(e["job_type"]),
                    "workspace_name": str(e["workspace_name"]),
                    "item_type": str(e["item_type"]),
                    "catalog_name": str(e["catalog_name"]) if e.get("catalog_name") is not None else None,
                    "schema_name": str(e["schema_name"]) if e.get("schema_name") is not None else None,
                    "item_name": str(e["item_name"])[:500] if e.get("item_name") is not None else None,
                    "error_message": err_msg,
                    "error_timestamp": e.get("error_timestamp", load_ts),
                    "_load_timestamp": load_ts,
                })
            df = spark.createDataFrame(rows, JOB_ERRORS_SCHEMA)
            parsed = parse_target_table(JOB_ERRORS_TABLE)
            if batch_start == 0:
                try:
                    spark.sql(f"CREATE CATALOG IF NOT EXISTS {parsed['catalog']}")
                    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {parsed['catalog']}.{parsed['schema']}")
                except Exception:
                    pass  # Catalog/schema may already exist; proceed with write

            if spark.catalog.tableExists(JOB_ERRORS_TABLE):
                df.write.format("delta").mode("append").saveAsTable(JOB_ERRORS_TABLE)
            else:
                df.write.format("delta").saveAsTable(JOB_ERRORS_TABLE)
        logger.info(f"Logged {len(errors)} errors to {JOB_ERRORS_TABLE}")
        return True
    except Exception as e:
        logger.warning(f"Failed to log job errors: {clean_error_message(str(e))}")
        return False


def run_housekeeping(spark, target_table: dict, retention_days: int, logger) -> int:
    """
    Delete records older than retention period from target table.
    
    Args:
        spark: SparkSession
        target_table: Parsed target table info
        retention_days: Number of days to retain data
        logger: Logger instance
        
    Returns:
        Number of rows deleted
    """
    from delta.tables import DeltaTable
    
    if retention_days <= 0:
        logger.info("Housekeeping skipped (retention_days <= 0)")
        return 0
    
    try:
        if not spark.catalog.tableExists(target_table['full_name']):
            logger.info("Target table doesn't exist, skipping housekeeping")
            return 0
        
        cutoff_date = datetime.now() - timedelta(days=retention_days)
        cutoff_str = cutoff_date.strftime("%Y-%m-%d %H:%M:%S")
        
        count_before = spark.table(target_table['full_name']).count()
        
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
