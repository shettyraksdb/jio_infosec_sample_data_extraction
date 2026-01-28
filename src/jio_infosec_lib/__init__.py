"""
JIO InfoSec PII Extraction Library

A library for extracting PII configurations and sample data from
Unity Catalog tables and volumes across Databricks workspaces.
"""

__version__ = "1.0.0"
__author__ = "JIO InfoSec Team"

from jio_infosec_lib.utils import (
    ThreadSafeCollector,
    clean_error_message,
    parse_target_table,
    setup_logging,
)

from jio_infosec_lib.table_extractor import run_table_extraction
from jio_infosec_lib.pii_extractor import run_pii_extraction
from jio_infosec_lib.volume_extractor import run_volume_extraction

__all__ = [
    # Version
    "__version__",
    # Utilities
    "ThreadSafeCollector",
    "clean_error_message",
    "parse_target_table",
    "setup_logging",
    # Main functions
    "run_table_extraction",
    "run_pii_extraction",
    "run_volume_extraction",
]
