# Databricks notebook source
# MAGIC %md
# MAGIC # PII Config Table Extraction
# MAGIC 
# MAGIC Extracts data from all accessible instances of a source table across Unity Catalogs 
# MAGIC and consolidates into a single target table.

# COMMAND ----------

# Parameters
dbutils.widgets.text("source_table", "table_name", "Source Table Name")
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")

# COMMAND ----------

import re
import json
import logging
from datetime import datetime
from pyspark.sql.functions import lit, current_timestamp
from functools import reduce
from delta.tables import DeltaTable

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Table merge key mapping
TABLE_MERGE_KEYS = {
    "pii_tag_column_mapping": ["catalog_name", "schema_name", "table_name", "column_name"],
    "pii_tag_mask_mapping": ["pii_tag", "masking_function", "_source_table"]
}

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


def find_table_instances(table_name: str) -> list:
    """Find all instances of a table in Unity Catalog."""
    query = f"""
        SELECT table_catalog, table_schema, table_name
        FROM system.information_schema.tables
        WHERE LOWER(table_name) = LOWER('{table_name}')
        ORDER BY table_catalog, table_schema
    """
    try:
        return [
            f"{row['table_catalog']}.{row['table_schema']}.{row['table_name']}"
            for row in spark.sql(query).collect()
        ]
    except Exception:
        return []


def load_accessible_tables(table_name: str) -> dict:
    """Load data from all accessible instances of a table."""
    instances = find_table_instances(table_name)
    
    result = {
        "source_name": table_name,
        "instances_found": len(instances),
        "loaded": [],
        "failed": [],
        "dataframes": [],
        "total_rows": 0
    }
    
    if not instances:
        result["error"] = f"No table '{table_name}' found in system.information_schema.tables"
        return result
    
    logger.info(f"Found {len(instances)} instance(s) of '{table_name}'")
    
    for full_path in instances:
        try:
            df = spark.table(full_path)
            row_count = df.count()
            
            # Add source tracking
            df_tagged = df.withColumn("_source_table", lit(full_path)) \
                          .withColumn("_extract_timestamp", current_timestamp())
            
            result["dataframes"].append(df_tagged)
            result["total_rows"] += row_count
            result["loaded"].append({"path": full_path, "rows": row_count})
            logger.info(f"  ✓ {full_path}: {row_count} rows")
            
        except Exception as e:
            result["failed"].append({"path": full_path, "error": clean_error_message(str(e))})
            logger.warning(f"  ✗ {full_path}: No access")
    
    # Combine DataFrames
    if result["dataframes"]:
        result["combined_df"] = reduce(
            lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True),
            result["dataframes"]
        ) if len(result["dataframes"]) > 1 else result["dataframes"][0]
    
    return result

# COMMAND ----------

# Get parameters
source_table_name = dbutils.widgets.get("source_table").strip()
target_table = parse_target_table(dbutils.widgets.get("target_table"))

logger.info(f"Source: {source_table_name}")
logger.info(f"Target: {target_table['full_name']}")

# COMMAND ----------

# Load all accessible source tables
load_result = load_accessible_tables(source_table_name)

# Check if any data was loaded
if not load_result.get("dataframes"):
    error_msg = load_result.get("error", "No accessible source tables found")
    logger.error(error_msg)
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "source": source_table_name,
        "target": target_table["full_name"],
        "error": error_msg,
        "failed_sources": load_result.get("failed", [])
    }))

df_combined = load_result["combined_df"]
logger.info(f"Total rows loaded: {load_result['total_rows']} from {len(load_result['loaded'])} source(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Preview

# COMMAND ----------

# Show sample data
display(df_combined.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Target

# COMMAND ----------

# Set catalog and schema
spark.sql(f"USE CATALOG {target_table['catalog']}")
spark.sql(f"USE SCHEMA {target_table['schema']}")

# Get merge keys for this table
merge_keys = TABLE_MERGE_KEYS.get(source_table_name)

if not merge_keys:
    error_msg = f"No merge keys defined for table '{source_table_name}'"
    logger.error(error_msg)
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "source": source_table_name,
        "target": target_table["full_name"],
        "error": error_msg
    }))

# Use MERGE for tables with defined keys
logger.info(f"Merging {load_result['total_rows']} rows to {target_table['full_name']} using keys: {merge_keys}")

try:
    # Check if target table exists
    if spark.catalog.tableExists(target_table['full_name']):
        # Build merge condition
        merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in merge_keys])
        
        # Perform MERGE
        delta_table = DeltaTable.forName(spark, target_table['full_name'])
        delta_table.alias("target").merge(
            df_combined.alias("source"),
            merge_condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        # Target table doesn't exist, create it
        logger.info(f"Target table doesn't exist. Creating {target_table['full_name']}")
        df_combined.write.format("delta").saveAsTable(target_table['full_name'])
except Exception as e:
    error_msg = f"Merge failed: {clean_error_message(str(e))}"
    logger.error(error_msg)
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "source": source_table_name,
        "target": target_table["full_name"],
        "error": error_msg
    }))

# Verify
target_count = spark.table(target_table['full_name']).count()
logger.info(f"Write complete. Target table has {target_count} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

# Final summary
summary = {
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
    "source_table": source_table_name,
    "target_table": target_table["full_name"],
    "write_mode": "merge",
    "merge_keys": merge_keys,
    "sources_loaded": len(load_result["loaded"]),
    "sources_failed": len(load_result["failed"]),
    "rows_in_target": target_count,
    "loaded_from": [s["path"] for s in load_result["loaded"]]
}

print(json.dumps(summary, indent=2))

# COMMAND ----------

# Exit with status
dbutils.notebook.exit(json.dumps(summary))
