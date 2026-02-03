"""
Shared utilities for JIO InfoSec extraction library.
"""

import re
import json
import logging
from threading import Lock
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType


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


# =============================================================================
# CONSTANTS
# =============================================================================

# Schemas/catalogs to exclude from discovery
EXCLUDED_SCHEMAS = {
    'information_schema', '__internal__', 'default', 'samples',
    'accuweather', 'bakehouse', 'tpcds_sf1', 'nytaxi'
}
EXCLUDED_CATALOG_PREFIXES = ('system', '__', 'jio_infosec_prod', 'samples')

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
