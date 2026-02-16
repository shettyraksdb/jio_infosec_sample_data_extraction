"""
Volume Sample Data Extraction Module

Extracts sample data from files stored in Unity Catalog Volumes.
Supports CSV, JSON, Parquet, and text files.
"""

import gc
import json
import uuid
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from delta.tables import DeltaTable

from .utils import (
    ThreadSafeCollector,
    clean_error_message,
    setup_logging,
    run_housekeeping,
    log_job_metrics,
    log_job_errors,
    should_exclude_catalog_schema,
    VOLUME_SAMPLE_SCHEMA,
    VOLUME_MERGE_KEYS,
    SUPPORTED_EXTENSIONS,
)


def get_file_extension(file_path: str) -> str:
    """Extract file extension from path."""
    if '.' in file_path:
        return '.' + file_path.rsplit('.', 1)[-1].lower()
    return ''


def discover_volumes(spark, logger) -> list:
    """
    Discover all accessible volumes in Unity Catalog.
    
    Args:
        spark: SparkSession
        logger: Logger instance
        
    Returns:
        List of volume info dicts
    """
    query = """
        SELECT 
            volume_catalog,
            volume_schema,
            volume_name,
            volume_type
        FROM system.information_schema.volumes
        ORDER BY volume_catalog, volume_schema, volume_name
    """
    
    try:
        volumes_df = spark.sql(query)
        volumes = []
        
        collected_rows = volumes_df.collect()
        for row in collected_rows:
            catalog = row['volume_catalog']
            schema = row['volume_schema']
            volume_name = row['volume_name']
            
            if not should_exclude_catalog_schema(catalog, schema):
                volume_path = f"/Volumes/{catalog}/{schema}/{volume_name}"
                volumes.append({
                    "catalog": catalog,
                    "schema": schema,
                    "volume_name": volume_name,
                    "volume_type": row['volume_type'],
                    "volume_path": volume_path
                })
        
        # Release memory from collected data
        del collected_rows
        gc.collect()
        
        return volumes
    except Exception as e:
        logger.error(f"Failed to discover volumes: {clean_error_message(str(e))}")
        return []


def list_files_in_volume(dbutils, volume_path: str, max_files: int, logger) -> list:
    """
    List files in a volume (non-recursive, top-level only).
    
    Args:
        dbutils: Databricks utilities
        volume_path: Path to the volume
        max_files: Maximum number of files to return
        logger: Logger instance
        
    Returns:
        List of file info dicts
    """
    files = []
    try:
        file_list = dbutils.fs.ls(volume_path)
        
        for file_info in file_list:
            if file_info.path.endswith('/'):
                continue
            
            ext = get_file_extension(file_info.name)
            if ext in SUPPORTED_EXTENSIONS:
                files.append({
                    "path": file_info.path,
                    "name": file_info.name,
                    "size": file_info.size,
                    "extension": ext
                })
            
            if len(files) >= max_files:
                break
                
    except Exception as e:
        logger.debug(f"Could not list files in {volume_path}: {clean_error_message(str(e))}")
    
    return files


def read_file_sample(spark, file_path: str, file_ext: str, sample_rows: int) -> tuple:
    """
    Read sample rows from a file.
    
    Args:
        spark: SparkSession
        file_path: Full path to the file
        file_ext: File extension
        sample_rows: Number of rows to sample
        
    Returns:
        Tuple of (sample_json, error_msg)
    """
    try:
        read_path = file_path.replace("dbfs:", "")
        
        if file_ext == '.csv':
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(read_path)
        elif file_ext == '.tsv':
            df = spark.read.option("header", "true").option("inferSchema", "true").option("sep", "\t").csv(read_path)
        elif file_ext == '.json':
            df = spark.read.json(read_path)
        elif file_ext == '.parquet':
            df = spark.read.parquet(read_path)
        elif file_ext == '.txt':
            df = spark.read.text(read_path)
        else:
            return None, f"Unsupported file format: {file_ext}"
        
        sample_df = df.limit(sample_rows)
        json_rows = sample_df.toJSON().collect()
        sample_json = json.dumps(json_rows)
        
        # Release memory from collected data
        del json_rows
        gc.collect()
        
        return sample_json, None
        
    except Exception as e:
        return None, clean_error_message(str(e))


def extract_volume_sample(
    spark,
    volume_info: dict,
    file_info: dict,
    workspace_name: str,
    sample_rows: int
) -> dict:
    """
    Extract sample data from a file in a volume.
    
    Args:
        spark: SparkSession
        volume_info: Volume info dict
        file_info: File info dict
        workspace_name: Workspace identifier
        sample_rows: Number of rows to sample
        
    Returns:
        Result dict with sample data or error
    """
    sample_json, error = read_file_sample(
        spark,
        file_info["path"],
        file_info["extension"],
        sample_rows
    )
    
    return {
        "success": error is None,
        "workspace_name": workspace_name,
        "catalog_name": volume_info["catalog"],
        "schema_name": volume_info["schema"],
        "volume_name": volume_info["volume_name"],
        "file_path": file_info["name"],
        "file_format": file_info["extension"].lstrip('.'),
        "file_size_bytes": file_info["size"],
        "sample_data": sample_json,
        "error": error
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
    
    rows = []
    for r in results:
        rows.append({
            "workspace_name": r["workspace_name"],
            "catalog_name": r["catalog_name"],
            "schema_name": r["schema_name"],
            "volume_name": r["volume_name"],
            "file_path": r["file_path"],
            "file_format": r.get("file_format"),
            "file_size_bytes": r.get("file_size_bytes"),
            "sample_data": r.get("sample_data"),
            "error_msg": r.get("error"),
            "_load_timestamp": load_timestamp
        })
    
    df_batch = spark.createDataFrame(rows, VOLUME_SAMPLE_SCHEMA)
    
    try:
        if spark.catalog.tableExists(target_table['full_name']):
            merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in VOLUME_MERGE_KEYS])
            
            delta_table = DeltaTable.forName(spark, target_table['full_name'])
            delta_table.alias("target").merge(
                df_batch.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            logger.info(f"Target table doesn't exist. Creating {target_table['full_name']}")
            df_batch.write.format("delta").saveAsTable(target_table['full_name'])
        
        return len(rows)
    except Exception as e:
        logger.error(f"Failed to write batch: {clean_error_message(str(e))}")
        raise


def extract_all_volume_samples(
    spark,
    dbutils,
    volumes: list,
    workspace_name: str,
    sample_rows: int,
    max_files_per_volume: int,
    max_workers: int,
    target_table: dict,
    logger
) -> tuple:
    """
    Extract samples from all volumes in parallel.
    
    Args:
        spark: SparkSession
        dbutils: Databricks utilities
        volumes: List of volume info dicts
        workspace_name: Workspace identifier
        sample_rows: Rows to sample per file
        max_files_per_volume: Max files per volume
        max_workers: Parallel workers
        target_table: Target table info
        logger: Logger instance
        
    Returns:
        Tuple of (total_written, successful, failed, files_processed, failed_results)
    """
    collector = ThreadSafeCollector()
    load_timestamp = datetime.now()
    total_written = 0
    
    # Build list of all files to process
    all_files = []
    for volume_info in volumes:
        files = list_files_in_volume(dbutils, volume_info["volume_path"], max_files_per_volume, logger)
        for file_info in files:
            all_files.append((volume_info, file_info))
    
    total = len(all_files)
    logger.info(f"Found {total} files to sample across {len(volumes)} volumes")
    
    if total == 0:
        return 0, 0, 0, 0, []
    
    def process_file(args):
        volume_info, file_info = args
        result = extract_volume_sample(spark, volume_info, file_info, workspace_name, sample_rows)
        count = collector.add_result(result)
        
        if count % 50 == 0:
            logger.info(f"Progress: {count}/{total} files processed")
        
        return result
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(process_file, args): args for args in all_files}
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                logger.debug(f"Extraction error: {clean_error_message(str(e))}")
    
    results = collector.get_and_clear_results()
    failed_results = [r for r in results if not r.get("success")]
    if results:
        try:
            total_written = write_batch_to_target(spark, results, target_table, load_timestamp, logger)
            logger.info(f"Wrote {total_written} rows to target table")
        except Exception as e:
            logger.error(f"Write failed: {clean_error_message(str(e))}")

    successful, failed, processed = collector.get_counts()
    return total_written, successful, failed, processed, failed_results


def run_volume_extraction(
    spark,
    dbutils,
    target_table: str,
    workspace_name: str,
    sample_rows: int = 10,
    max_files_per_volume: int = 5,
    max_workers: int = 10,
    retention_days: int = 90
) -> dict:
    """
    Main entry point for volume sample extraction.
    
    Args:
        spark: SparkSession
        dbutils: Databricks utilities
        target_table: Target table name (catalog.schema.table)
        workspace_name: Workspace identifier
        sample_rows: Rows per file (default: 10)
        max_files_per_volume: Max files per volume (default: 5)
        max_workers: Parallel workers (default: 10)
        retention_days: Data retention period (default: 90)
        
    Returns:
        Summary dict with extraction results
    """
    from .utils import parse_target_table
    
    logger = setup_logging("volume_extractor")
    target = parse_target_table(target_table)
    
    logger.info(f"Workspace: {workspace_name}")
    logger.info(f"Target table: {target['full_name']}")
    logger.info(f"Sample rows per file: {sample_rows}")
    logger.info(f"Max files per volume: {max_files_per_volume}")
    logger.info(f"Max workers: {max_workers}")
    logger.info(f"Retention days: {retention_days}")
    
    # Set catalog and schema
    spark.sql(f"USE CATALOG {target['catalog']}")
    spark.sql(f"USE SCHEMA {target['schema']}")
    
    # Housekeeping
    housekeeping_deleted = run_housekeeping(spark, target, retention_days, logger)
    
    # Discover volumes
    volumes = discover_volumes(spark, logger)
    
    if not volumes:
        logger.info("No accessible volumes found in Unity Catalog - nothing to process")
        job_id = str(uuid.uuid4())
        end_time = datetime.now()
        log_job_metrics(spark, {
            "job_id": job_id,
            "job_type": "volume_extraction",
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
                "sample_rows": sample_rows,
                "max_files_per_volume": max_files_per_volume,
                "max_workers": max_workers,
                "retention_days": retention_days,
            },
        }, logger)
        return {
            "status": "SUCCESS",
            "timestamp": datetime.now().isoformat(),
            "workspace_name": workspace_name,
            "target_table": target["full_name"],
            "message": "No volumes found to process",
            "volumes_discovered": 0,
            "files_processed": 0,
            "files_successful": 0,
            "files_failed": 0,
            "rows_written": 0,
            "housekeeping_deleted": housekeeping_deleted
        }
    
    logger.info(f"Discovered {len(volumes)} volumes")
    
    # Extract samples
    start_time = datetime.now()
    
    total_written, successful, failed, files_processed, failed_results = extract_all_volume_samples(
        spark=spark,
        dbutils=dbutils,
        volumes=volumes,
        workspace_name=workspace_name,
        sample_rows=sample_rows,
        max_files_per_volume=max_files_per_volume,
        max_workers=max_workers,
        target_table=target,
        logger=logger
    )

    end_time = datetime.now()
    extraction_duration = (end_time - start_time).total_seconds()
    job_id = str(uuid.uuid4())

    # Log metrics and errors to Delta tables
    job_status = "FAILED" if total_written == 0 else "SUCCESS"
    log_job_metrics(spark, {
        "job_id": job_id,
        "job_type": "volume_extraction",
        "workspace_name": workspace_name,
        "status": job_status,
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": extraction_duration,
        "items_discovered": len(volumes),
        "items_processed": files_processed,
        "items_successful": successful,
        "items_failed": failed,
        "rows_written": total_written,
        "error_message": "No samples could be extracted from any volume" if total_written == 0 else None,
        "parameters": {
            "sample_rows": sample_rows,
            "max_files_per_volume": max_files_per_volume,
            "max_workers": max_workers,
            "retention_days": retention_days,
        },
    }, logger)
    if failed_results:
        log_job_errors(spark, [
            {
                "job_id": job_id,
                "job_type": "volume_extraction",
                "workspace_name": r["workspace_name"],
                "item_type": "file",
                "catalog_name": r.get("catalog_name"),
                "schema_name": r.get("schema_name"),
                "item_name": r.get("file_path"),
                "error_message": r.get("error"),
            }
            for r in failed_results
        ], logger)

    if total_written == 0:
        # Determine if this is a real failure or just nothing to do
        if successful == 0 and failed > 0:
            # All files failed - this IS an error
            return {
                "status": "FAILED",
                "workspace": workspace_name,
                "target": target["full_name"],
                "error": f"All {failed} file(s) failed extraction",
                "volumes_discovered": len(volumes),
                "files_attempted": files_processed,
                "files_failed": failed
            }
        else:
            # No files to process or no volumes with files - SUCCESS
            return {
                "status": "SUCCESS",
                "timestamp": datetime.now().isoformat(),
                "workspace_name": workspace_name,
                "target_table": target["full_name"],
                "message": "No new samples to extract - no files found in volumes",
                "volumes_discovered": len(volumes),
                "files_processed": files_processed,
                "files_successful": successful,
                "files_failed": failed,
                "rows_written": 0,
                "housekeeping_deleted": housekeeping_deleted,
                "extraction_duration_seconds": round(extraction_duration, 1)
            }
    
    target_count = spark.table(target['full_name']).count()
    
    return {
        "status": "SUCCESS",
        "timestamp": datetime.now().isoformat(),
        "workspace_name": workspace_name,
        "target_table": target["full_name"],
        "sample_rows_per_file": sample_rows,
        "max_files_per_volume": max_files_per_volume,
        "max_workers": max_workers,
        "retention_days": retention_days,
        "volumes_discovered": len(volumes),
        "files_processed": files_processed,
        "files_successful": successful,
        "files_failed": failed,
        "rows_written": total_written,
        "housekeeping_deleted": housekeeping_deleted,
        "extraction_duration_seconds": round(extraction_duration, 1),
        "total_rows_in_target": target_count
    }
