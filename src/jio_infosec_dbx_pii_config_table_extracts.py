# Databricks notebook source
# MAGIC %md
# MAGIC # Table Consolidation - Unity Catalog
# MAGIC 
# MAGIC Consolidates data from 2 tables across different Unity Catalogs into a single table.
# MAGIC 
# MAGIC **Uses:** `system.information_schema.tables` to validate table existence
# MAGIC 
# MAGIC **Input Format:** 3-level namespace → `catalog_name.schema_name.table_name`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Configuration Widgets
# MAGIC 
# MAGIC Enter table names using **3-level namespace**: `catalog.schema.table`

# COMMAND ----------

# Create widgets for source and target tables using 3-level namespace
dbutils.widgets.text("source_table_1", "catalog_1.schema_1.table_1", "Source Table 1 (catalog.schema.table)")
dbutils.widgets.text("source_table_2", "catalog_2.schema_2.table_2", "Source Table 2 (catalog.schema.table)")
dbutils.widgets.text("target_table", "target_catalog.target_schema.consolidated_table", "Target Table (catalog.schema.table)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔧 Parse 3-Level Namespace

# COMMAND ----------

def parse_table_namespace(full_table_name: str) -> dict:
    """
    Parse a 3-level namespace table name into catalog, schema, and table components.
    
    Args:
        full_table_name: Table name in format 'catalog.schema.table'
    
    Returns:
        dict: Dictionary with 'catalog', 'schema', 'table' keys
    
    Raises:
        ValueError: If table name doesn't have exactly 3 parts
    """
    parts = full_table_name.strip().split(".")
    
    if len(parts) != 3:
        raise ValueError(
            f"Invalid table name format: '{full_table_name}'. "
            f"Expected 3-level namespace: 'catalog.schema.table'"
        )
    
    return {
        "catalog": parts[0].strip(),
        "schema": parts[1].strip(),
        "table": parts[2].strip(),
        "full_name": full_table_name.strip()
    }

# COMMAND ----------

# Get widget values
source_table_1_input = dbutils.widgets.get("source_table_1")
source_table_2_input = dbutils.widgets.get("source_table_2")
target_table_input = dbutils.widgets.get("target_table")

# Parse 3-level namespace
source_table_1 = parse_table_namespace(source_table_1_input)
source_table_2 = parse_table_namespace(source_table_2_input)
target_table = parse_table_namespace(target_table_input)

# Display parsed configuration
print("=" * 70)
print("  CONFIGURATION (3-Level Namespace)")
print("=" * 70)
print("\n📌 Source Table 1:")
print(f"   Full Name : {source_table_1['full_name']}")
print(f"   Catalog   : {source_table_1['catalog']}")
print(f"   Schema    : {source_table_1['schema']}")
print(f"   Table     : {source_table_1['table']}")

print("\n📌 Source Table 2:")
print(f"   Full Name : {source_table_2['full_name']}")
print(f"   Catalog   : {source_table_2['catalog']}")
print(f"   Schema    : {source_table_2['schema']}")
print(f"   Table     : {source_table_2['table']}")

print("\n🎯 Target Table:")
print(f"   Full Name : {target_table['full_name']}")
print(f"   Catalog   : {target_table['catalog']}")
print(f"   Schema    : {target_table['schema']}")
print(f"   Table     : {target_table['table']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Step 1: Check Table Existence using system.information_schema.tables

# COMMAND ----------

def check_table_exists_in_system(catalog_name: str, schema_name: str, table_name: str) -> dict:
    """
    Check if a table exists using system.information_schema.tables
    
    Args:
        catalog_name: Unity Catalog name
        schema_name: Schema/database name
        table_name: Table name
    
    Returns:
        dict: Result with 'exists' boolean and 'details' if found
    """
    query = f"""
        SELECT 
            table_catalog,
            table_schema,
            table_name,
            table_type,
            created,
            last_altered
        FROM system.information_schema.tables
        WHERE LOWER(table_catalog) = LOWER('{catalog_name}')
          AND LOWER(table_schema) = LOWER('{schema_name}')
          AND LOWER(table_name) = LOWER('{table_name}')
    """
    
    result_df = spark.sql(query)
    exists = result_df.count() > 0
    
    result = {
        "exists": exists,
        "full_name": f"{catalog_name}.{schema_name}.{table_name}",
        "details": None
    }
    
    if exists:
        row = result_df.collect()[0]
        result["details"] = {
            "table_type": row["table_type"],
            "created": str(row["created"]),
            "last_altered": str(row["last_altered"])
        }
    
    return result

# COMMAND ----------

def validate_table(table_config: dict, table_label: str) -> bool:
    """
    Validate a single table exists and display results
    """
    print(f"\n🔎 Checking {table_label}: {table_config['full_name']}")
    print("-" * 50)
    
    result = check_table_exists_in_system(
        table_config["catalog"],
        table_config["schema"],
        table_config["table"]
    )
    
    if result["exists"]:
        print(f"   ✅ Status: FOUND in system.information_schema.tables")
        print(f"   📋 Table Type   : {result['details']['table_type']}")
        print(f"   📅 Created      : {result['details']['created']}")
        print(f"   🔄 Last Altered : {result['details']['last_altered']}")
        return True
    else:
        print(f"   ❌ Status: NOT FOUND in system.information_schema.tables")
        return False

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Source Table 1

# COMMAND ----------

table1_exists = validate_table(source_table_1, "Source Table 1")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Source Table 2

# COMMAND ----------

table2_exists = validate_table(source_table_2, "Source Table 2")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check Target Catalog and Schema Exist

# COMMAND ----------

def check_catalog_exists(catalog_name: str) -> bool:
    """Check if catalog exists using system.information_schema.catalogs"""
    query = f"""
        SELECT catalog_name
        FROM system.information_schema.catalogs
        WHERE LOWER(catalog_name) = LOWER('{catalog_name}')
    """
    return spark.sql(query).count() > 0


def check_schema_exists(catalog_name: str, schema_name: str) -> bool:
    """Check if schema exists using system.information_schema.schemata"""
    query = f"""
        SELECT schema_name
        FROM system.information_schema.schemata
        WHERE LOWER(catalog_name) = LOWER('{catalog_name}')
          AND LOWER(schema_name) = LOWER('{schema_name}')
    """
    return spark.sql(query).count() > 0

# COMMAND ----------

print(f"\n🎯 Validating Target Location: {target_table['full_name']}")
print("-" * 50)

target_catalog_exists = check_catalog_exists(target_table["catalog"])
print(f"   Catalog '{target_table['catalog']}': {'✅ EXISTS' if target_catalog_exists else '❌ NOT FOUND'}")

if target_catalog_exists:
    target_schema_exists = check_schema_exists(target_table["catalog"], target_table["schema"])
    print(f"   Schema '{target_table['schema']}': {'✅ EXISTS' if target_schema_exists else '❌ NOT FOUND'}")
else:
    target_schema_exists = False

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Validation Summary

# COMMAND ----------

print("\n" + "=" * 70)
print("  VALIDATION SUMMARY")
print("=" * 70)

print(f"\n   Source Table 1 : {source_table_1['full_name']}")
print(f"   Status         : {'✅ FOUND' if table1_exists else '❌ NOT FOUND'}")

print(f"\n   Source Table 2 : {source_table_2['full_name']}")
print(f"   Status         : {'✅ FOUND' if table2_exists else '❌ NOT FOUND'}")

print(f"\n   Target Table   : {target_table['full_name']}")
print(f"   Catalog Status : {'✅ EXISTS' if target_catalog_exists else '❌ NOT FOUND'}")
print(f"   Schema Status  : {'✅ EXISTS' if target_schema_exists else '❌ NOT FOUND'}")

# Overall validation
all_valid = table1_exists and table2_exists and target_catalog_exists and target_schema_exists

print("\n" + "=" * 70)
if all_valid:
    print("   ✅ SUCCESS: All validations passed!")
    print("   Ready to proceed to Step 2: Read and consolidate tables")
else:
    print("   ❌ VALIDATION FAILED")
    if not table1_exists:
        print(f"      → Source Table 1 not found: {source_table_1['full_name']}")
    if not table2_exists:
        print(f"      → Source Table 2 not found: {source_table_2['full_name']}")
    if not target_catalog_exists:
        print(f"      → Target catalog not found: {target_table['catalog']}")
    if not target_schema_exists:
        print(f"      → Target schema not found: {target_table['catalog']}.{target_table['schema']}")
print("=" * 70)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔎 Helper: List Tables in a Catalog
# MAGIC 
# MAGIC Use this to discover available tables in a catalog.

# COMMAND ----------

def list_tables_in_catalog(catalog_name: str, schema_name: str = None):
    """
    List all tables in a catalog using system.information_schema.tables
    """
    print(f"\n📊 Tables in catalog: {catalog_name}")
    if schema_name:
        print(f"   Filtered by schema: {schema_name}")
    print("-" * 60)
    
    query = f"""
        SELECT 
            table_catalog,
            table_schema,
            table_name,
            table_type
        FROM system.information_schema.tables
        WHERE LOWER(table_catalog) = LOWER('{catalog_name}')
    """
    
    if schema_name:
        query += f" AND LOWER(table_schema) = LOWER('{schema_name}')"
    
    query += " ORDER BY table_schema, table_name"
    
    result_df = spark.sql(query)
    display(result_df)
    
    print(f"\nTotal tables found: {result_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Example: List tables in a catalog
# MAGIC 
# MAGIC Uncomment and modify the cell below to list available tables:

# COMMAND ----------

# Uncomment to list tables in a specific catalog:
# list_tables_in_catalog("your_catalog_name")

# Or filter by schema:
# list_tables_in_catalog("your_catalog_name", "your_schema_name")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📤 Exit with Status

# COMMAND ----------

# Exit notebook with validation result
if all_valid:
    dbutils.notebook.exit("VALIDATION_SUCCESS")
else:
    raise Exception("Table validation failed. Check the summary above for details.")
