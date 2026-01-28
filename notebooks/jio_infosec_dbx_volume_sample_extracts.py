# Databricks notebook source
# MAGIC %md
# MAGIC # Volume Sample Data Extraction
# MAGIC 
# MAGIC Extracts sample data from files stored in Unity Catalog Volumes.
# MAGIC Supports CSV, JSON, Parquet, and text files.
# MAGIC 
# MAGIC **Note:** Core logic is in the jio_infosec_lib package.

# COMMAND ----------

# Parameters
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")
dbutils.widgets.text("workspace_name", "workspace", "Workspace identifier")
dbutils.widgets.text("sample_rows", "10", "Number of sample rows per file")
dbutils.widgets.text("max_files_per_volume", "5", "Maximum files to sample per volume")
dbutils.widgets.text("max_workers", "10", "Maximum parallel workers for extraction")
dbutils.widgets.text("retention_days", "90", "Days to retain data (older data will be deleted)")

# COMMAND ----------

import json
from pyspark.sql.functions import col

# Import from protected library
from jio_infosec_lib import run_volume_extraction

# COMMAND ----------

# Get parameters
params = {
    "target_table": dbutils.widgets.get("target_table").strip(),
    "workspace_name": dbutils.widgets.get("workspace_name").strip(),
    "sample_rows": int(dbutils.widgets.get("sample_rows").strip()),
    "max_files_per_volume": int(dbutils.widgets.get("max_files_per_volume").strip()),
    "max_workers": int(dbutils.widgets.get("max_workers").strip()),
    "retention_days": int(dbutils.widgets.get("retention_days").strip()),
}

print("Parameters:")
for k, v in params.items():
    print(f"  {k}: {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Extraction

# COMMAND ----------

# Execute extraction (all logic in protected package)
result = run_volume_extraction(
    spark=spark,
    dbutils=dbutils,
    **params
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Results

# COMMAND ----------

# Display result
print(json.dumps(result, indent=2))

# COMMAND ----------

# Show data preview if successful
if result.get("status") == "SUCCESS":
    target = params["target_table"]
    workspace = params["workspace_name"]
    
    display(
        spark.table(target)
        .filter(col("workspace_name") == workspace)
        .select("workspace_name", "catalog_name", "schema_name", "volume_name", "file_path", "file_format", "error_msg", "_load_timestamp")
        .orderBy(col("_load_timestamp").desc())
        .limit(20)
    )

# COMMAND ----------

# Exit with result
dbutils.notebook.exit(json.dumps(result))
