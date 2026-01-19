# Databricks notebook source
# MAGIC %md
# MAGIC # Table Sample Data Extraction
# MAGIC 
# MAGIC Extracts N sample records from all accessible tables across Unity Catalogs
# MAGIC and consolidates into a single target table with JSON-formatted sample data.
# MAGIC 
# MAGIC Excludes system tables and information_schema tables.

# COMMAND ----------

# Parameters
dbutils.widgets.text("sample_count", "10", "Number of sample records per table")
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")
dbutils.widgets.text("workspace_name", "workspace", "Workspace identifier")

# COMMAND ----------

import re
import json
import logging
from datetime import datetime
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import lit, current_timestamp
from delta.tables import DeltaTable

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Merge keys for the target table
MERGE_KEYS = ["workspace_name", "catalog_name", "schema_name", "table_name"]

# Schemas/catalogs to exclude
EXCLUDED_SCHEMAS = {'information_schema', '__internal__', 'default'}
EXCLUDED_CATALOG_PREFIXES = ('system', '__')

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


def extract_sample_as_json(table_info: dict, sample_count: int) -> dict:
    """
    Extract N sample records from a table and convert to JSON.
    
    Returns dict with sample_data (JSON string) or error.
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
            "sample_data": sample_json,
            "row_count": len(json_rows)
        }
        
    except Exception as e:
        return {
            "success": False,
            "error": clean_error_message(str(e)),
            "sample_data": None,
            "row_count": 0
        }

# COMMAND ----------

# Get parameters
sample_count = int(dbutils.widgets.get("sample_count").strip())
target_table = parse_target_table(dbutils.widgets.get("target_table"))
workspace_name = dbutils.widgets.get("workspace_name").strip()

logger.info(f"Workspace: {workspace_name}")
logger.info(f"Sample count per table: {sample_count}")
logger.info(f"Target table: {target_table['full_name']}")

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
# MAGIC ## Extract Samples

# COMMAND ----------

# Extract samples from each table
results = []
successful = 0
failed = 0

for i, table_info in enumerate(tables):
    if (i + 1) % 100 == 0:
        logger.info(f"Progress: {i + 1}/{len(tables)} tables processed")
    
    extraction = extract_sample_as_json(table_info, sample_count)
    
    if extraction["success"]:
        results.append({
            "workspace_name": workspace_name,
            "catalog_name": table_info["catalog"],
            "schema_name": table_info["schema"],
            "table_name": table_info["table"],
            "sample_data": extraction["sample_data"]
        })
        successful += 1
    else:
        failed += 1
        logger.debug(f"  ✗ {table_info['full_path']}: {extraction['error']}")

logger.info(f"Extraction complete: {successful} successful, {failed} failed out of {len(tables)} tables")

# COMMAND ----------

# Check if any samples were extracted
if not results:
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

# Create DataFrame from results
schema = StructType([
    StructField("workspace_name", StringType(), False),
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("sample_data", StringType(), True)
])

df_samples = spark.createDataFrame(results, schema)

# Add extract timestamp
df_samples = df_samples.withColumn("_extract_timestamp", current_timestamp())

logger.info(f"Created DataFrame with {df_samples.count()} sample records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Preview

# COMMAND ----------

# Show sample data (limited columns for readability)
display(df_samples.select("workspace_name", "catalog_name", "schema_name", "table_name", "_extract_timestamp").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Target

# COMMAND ----------

# Set catalog and schema
spark.sql(f"USE CATALOG {target_table['catalog']}")
spark.sql(f"USE SCHEMA {target_table['schema']}")

logger.info(f"Merging {len(results)} rows to {target_table['full_name']} using keys: {MERGE_KEYS}")

try:
    # Check if target table exists
    if spark.catalog.tableExists(target_table['full_name']):
        # Build merge condition
        merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in MERGE_KEYS])
        
        # Perform MERGE
        delta_table = DeltaTable.forName(spark, target_table['full_name'])
        delta_table.alias("target").merge(
            df_samples.alias("source"),
            merge_condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        # Target table doesn't exist, create it
        logger.info(f"Target table doesn't exist. Creating {target_table['full_name']}")
        df_samples.write.format("delta").saveAsTable(target_table['full_name'])
except Exception as e:
    error_msg = f"Merge failed: {clean_error_message(str(e))}"
    logger.error(error_msg)
    dbutils.notebook.exit(json.dumps({
        "status": "FAILED",
        "workspace": workspace_name,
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
    "workspace_name": workspace_name,
    "target_table": target_table["full_name"],
    "sample_count_per_table": sample_count,
    "tables_discovered": len(tables),
    "tables_sampled": successful,
    "tables_failed": failed,
    "rows_in_target": target_count
}

print(json.dumps(summary, indent=2))

# COMMAND ----------

# Exit with status
dbutils.notebook.exit(json.dumps(summary))
