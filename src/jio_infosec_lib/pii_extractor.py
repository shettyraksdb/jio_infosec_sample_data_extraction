"""
PII Config Table Extraction Module

Extracts data from all accessible instances of PII configuration tables
across Unity Catalogs and consolidates into a single target table.
"""

import gc
import json
from datetime import datetime
from functools import reduce
from pyspark.sql.functions import lit, current_timestamp
from delta.tables import DeltaTable

from .utils import (
    clean_error_message,
    setup_logging,
    PII_TABLE_MERGE_KEYS,
)


def find_table_instances(spark, table_name: str, logger) -> list:
    """
    Find all instances of a table in Unity Catalog.
    
    Args:
        spark: SparkSession
        table_name: Name of the table to find
        logger: Logger instance
        
    Returns:
        List of full table paths (catalog.schema.table)
    """
    query = f"""
        SELECT table_catalog, table_schema, table_name
        FROM system.information_schema.tables
        WHERE LOWER(table_name) = LOWER('{table_name}')
        ORDER BY table_catalog, table_schema
    """
    try:
        collected_rows = spark.sql(query).collect()
        result = [
            f"{row['table_catalog']}.{row['table_schema']}.{row['table_name']}"
            for row in collected_rows
        ]
        
        # Release memory from collected data
        del collected_rows
        gc.collect()
        
        return result
    except Exception as e:
        logger.error(f"Failed to find table instances: {clean_error_message(str(e))}")
        return []


def load_accessible_tables(spark, table_name: str, logger) -> dict:
    """
    Load data from all accessible instances of a table.
    
    Args:
        spark: SparkSession
        table_name: Name of the table to load
        logger: Logger instance
        
    Returns:
        Dict with loaded dataframes and metadata
    """
    instances = find_table_instances(spark, table_name, logger)
    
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
            logger.info(f"  Loaded {full_path}: {row_count} rows")
            
        except Exception as e:
            result["failed"].append({"path": full_path, "error": clean_error_message(str(e))})
            logger.warning(f"  Failed {full_path}: No access")
    
    # Combine DataFrames
    if result["dataframes"]:
        result["combined_df"] = reduce(
            lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True),
            result["dataframes"]
        ) if len(result["dataframes"]) > 1 else result["dataframes"][0]
    
    return result


def write_to_target(spark, df_combined, target_table: dict, source_table_name: str, logger) -> int:
    """
    Write combined dataframe to target table using MERGE.
    
    Args:
        spark: SparkSession
        df_combined: Combined DataFrame to write
        target_table: Parsed target table info
        source_table_name: Source table name (for merge key lookup)
        logger: Logger instance
        
    Returns:
        Row count in target table after write
    """
    # Get merge keys for this table
    merge_keys = PII_TABLE_MERGE_KEYS.get(source_table_name)
    
    if not merge_keys:
        raise ValueError(f"No merge keys defined for table '{source_table_name}'")
    
    logger.info(f"Merging to {target_table['full_name']} using keys: {merge_keys}")
    
    try:
        if spark.catalog.tableExists(target_table['full_name']):
            merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in merge_keys])
            
            delta_table = DeltaTable.forName(spark, target_table['full_name'])
            delta_table.alias("target").merge(
                df_combined.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            logger.info(f"Target table doesn't exist. Creating {target_table['full_name']}")
            df_combined.write.format("delta").saveAsTable(target_table['full_name'])
        
        return spark.table(target_table['full_name']).count()
        
    except Exception as e:
        raise Exception(f"Merge failed: {clean_error_message(str(e))}")


def run_pii_extraction(
    spark,
    dbutils,
    source_table: str,
    target_table: str
) -> dict:
    """
    Main entry point for PII config table extraction.
    
    Args:
        spark: SparkSession
        dbutils: Databricks utilities
        source_table: Source table name to find and consolidate
        target_table: Target table name (catalog.schema.table)
        
    Returns:
        Summary dict with extraction results
    """
    from .utils import parse_target_table
    
    logger = setup_logging("pii_extractor")
    target = parse_target_table(target_table)
    
    logger.info(f"Source: {source_table}")
    logger.info(f"Target: {target['full_name']}")
    
    # Load all accessible source tables
    load_result = load_accessible_tables(spark, source_table, logger)
    
    # Check if any data was loaded
    if not load_result.get("dataframes"):
        error_msg = load_result.get("error", "No accessible source tables found")
        return {
            "status": "FAILED",
            "source": source_table,
            "target": target["full_name"],
            "error": error_msg,
            "failed_sources": load_result.get("failed", [])
        }
    
    df_combined = load_result["combined_df"]
    logger.info(f"Total rows loaded: {load_result['total_rows']} from {len(load_result['loaded'])} source(s)")
    
    # Set catalog and schema
    spark.sql(f"USE CATALOG {target['catalog']}")
    spark.sql(f"USE SCHEMA {target['schema']}")
    
    # Get merge keys for validation
    merge_keys = PII_TABLE_MERGE_KEYS.get(source_table)
    
    if not merge_keys:
        return {
            "status": "FAILED",
            "source": source_table,
            "target": target["full_name"],
            "error": f"No merge keys defined for table '{source_table}'"
        }
    
    # Write to target
    try:
        target_count = write_to_target(spark, df_combined, target, source_table, logger)
        logger.info(f"Write complete. Target table has {target_count} rows")
    except Exception as e:
        return {
            "status": "FAILED",
            "source": source_table,
            "target": target["full_name"],
            "error": str(e)
        }
    
    return {
        "status": "SUCCESS",
        "timestamp": datetime.now().isoformat(),
        "source_table": source_table,
        "target_table": target["full_name"],
        "write_mode": "merge",
        "merge_keys": merge_keys,
        "sources_loaded": len(load_result["loaded"]),
        "sources_failed": len(load_result["failed"]),
        "rows_in_target": target_count,
        "loaded_from": [s["path"] for s in load_result["loaded"]]
    }
