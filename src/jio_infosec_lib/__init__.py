"""
JIO InfoSec PII Extraction Library

A library for extracting PII configurations and sample data from
Unity Catalog tables and volumes across Databricks workspaces.
"""

__version__ = "1.0.0"
__author__ = "JIO InfoSec Team"

# Use relative imports for PyArmor compatibility
from .utils import (
    ThreadSafeCollector,
    clean_error_message,
    parse_target_table,
    setup_logging,
    # Validation
    ValidationError,
    validate_positive_int,
    validate_table_name,
    validate_workspace_name,
    validate_extraction_params,
)

from .table_extractor import run_table_extraction
from .pii_extractor import run_pii_extraction
from .volume_extractor import run_volume_extraction

__all__ = [
    # Version
    "__version__",
    # Utilities
    "ThreadSafeCollector",
    "clean_error_message",
    "parse_target_table",
    "setup_logging",
    # Validation
    "ValidationError",
    "validate_positive_int",
    "validate_table_name",
    "validate_workspace_name",
    "validate_extraction_params",
    # Main functions
    "run_table_extraction",
    "run_pii_extraction",
    "run_volume_extraction",
]
