# Databricks notebook source
# MAGIC %md
# MAGIC # PII Config Table Extraction
# MAGIC 
# MAGIC Extracts data from all accessible instances of a source table across Unity Catalogs 
# MAGIC and consolidates into a single target table.
# MAGIC 
# MAGIC **Note:** Core logic is in the jio_infosec_lib package.

# COMMAND ----------

# Parameters
dbutils.widgets.text("source_table", "table_name", "Source Table Name")
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")

# COMMAND ----------

import json

# Import from protected library
from jio_infosec_lib import run_pii_extraction

# COMMAND ----------

# Get parameters
params = {
    "source_table": dbutils.widgets.get("source_table").strip(),
    "target_table": dbutils.widgets.get("target_table").strip(),
}

print("Parameters:")
for k, v in params.items():
    print(f"  {k}: {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Extraction

# COMMAND ----------

# Execute extraction (all logic in protected package)
result = run_pii_extraction(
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
    display(spark.table(target).limit(10))

# COMMAND ----------

# Exit with result
dbutils.notebook.exit(json.dumps(result))
