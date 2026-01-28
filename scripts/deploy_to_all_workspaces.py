#!/usr/bin/env python3
"""
Deploy Databricks Asset Bundle (DAB) to all available workspaces.

Features:
- Reads all profiles from ~/.databrickscfg
- Deploys DAB to each workspace
- Reports success/failure for each deployment
- Generates summary report in JSON and console format
- Supports parallel deployments
- Dry-run mode for testing
- Auto-detects state conflicts and retries with destroy

Usage:
    python deploy_to_all_workspaces.py
    python deploy_to_all_workspaces.py --dry-run
    python deploy_to_all_workspaces.py --parallel --max-workers 3
    python deploy_to_all_workspaces.py --target prod --var run_as_identity=user@domain.com
    python deploy_to_all_workspaces.py --profiles adb-123,adb-456
"""

import argparse
import configparser
import json
import os
import subprocess
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from enum import Enum


class DeploymentStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    VALIDATION_FAILED = "VALIDATION_FAILED"


def build_protected_wheel(bundle_path: str) -> bool:
    """
    Build the PyArmor-protected wheel package.
    
    Args:
        bundle_path: Path to the DAB bundle directory
        
    Returns:
        True if build succeeded, False otherwise
    """
    build_script = Path(bundle_path) / "scripts" / "build_protected_wheel.py"
    
    if not build_script.exists():
        print(f"  Warning: build_protected_wheel.py not found at {build_script}")
        print("  Skipping wheel build...")
        return True  # Not an error, just skip
    
    print("\n" + "=" * 70)
    print("  BUILDING PROTECTED WHEEL")
    print("=" * 70)
    
    # Check for virtual environment with build dependencies
    # Prefer .venv312 (Python 3.12 for Databricks compatibility)
    venv312_path = Path(bundle_path) / ".venv312"
    venv_path = Path(bundle_path) / ".venv"
    
    if venv312_path.exists() and (venv312_path / "bin" / "python").exists():
        python_executable = str(venv312_path / "bin" / "python")
        print(f"  Using Python 3.12 virtual environment: {venv312_path}")
    elif venv_path.exists() and (venv_path / "bin" / "python").exists():
        python_executable = str(venv_path / "bin" / "python")
        print(f"  Using virtual environment: {venv_path}")
    else:
        # Try to create venv and install dependencies
        print("  No virtual environment found. Creating one...")
        print("  NOTE: For Databricks compatibility, use Python 3.12:")
        print("        python3.12 -m venv .venv312")
        try:
            subprocess.run(
                [sys.executable, "-m", "venv", str(venv_path)],
                cwd=bundle_path,
                check=True,
                capture_output=True,
                timeout=60
            )
            venv_python = venv_path / "bin" / "python"
            print("  Installing build dependencies (pyarmor, build, wheel)...")
            subprocess.run(
                [str(venv_python), "-m", "pip", "install", "pyarmor", "build", "wheel", "--quiet"],
                cwd=bundle_path,
                check=True,
                capture_output=True,
                timeout=120
            )
            python_executable = str(venv_python)
            print("  ✓ Virtual environment created and dependencies installed")
        except Exception as e:
            print(f"  ✗ Failed to set up virtual environment: {e}")
            print("  Try manually: python3.12 -m venv .venv312 && source .venv312/bin/activate && pip install pyarmor build wheel")
            return False
    
    try:
        # Run the build script with venv python
        result = subprocess.run(
            [python_executable, str(build_script)],
            cwd=bundle_path,
            capture_output=True,
            text=True,
            timeout=300  # 5 minute timeout
        )
        
        if result.returncode == 0:
            print("  ✓ Wheel build completed successfully")
            # Show wheel location
            dist_dir = Path(bundle_path) / "dist"
            if dist_dir.exists():
                wheels = list(dist_dir.glob("*.whl"))
                if wheels:
                    print(f"  ✓ Built wheel: {wheels[0].name}")
            return True
        else:
            print(f"  ✗ Wheel build failed!")
            print(f"  STDOUT: {result.stdout[-500:] if result.stdout else 'None'}")
            print(f"  STDERR: {result.stderr[-500:] if result.stderr else 'None'}")
            return False
            
    except subprocess.TimeoutExpired:
        print("  ✗ Wheel build timed out (5 minutes)")
        return False
    except Exception as e:
        print(f"  ✗ Wheel build error: {e}")
        return False


# =============================================================================
# ERROR PATTERNS AND SOLUTIONS
# =============================================================================

# Dictionary mapping error patterns to (reason, solutions)
ERROR_PATTERNS: Dict[str, Tuple[str, List[str]]] = {
    # Authentication Errors
    "401": (
        "Authentication failed - Invalid or expired credentials",
        [
            "Run 'databricks auth login --profile <profile>' to refresh OAuth token",
            "Check if your access token has expired",
            "Verify service principal credentials are correct",
            "Ensure the service principal has proper API permissions"
        ]
    ),
    "403": (
        "Authorization failed - Insufficient permissions",
        [
            "Verify user/service principal has Workspace access",
            "Check if you have 'Can Manage' permissions on the deployment path",
            "Ensure the identity has permissions to create/modify jobs and notebooks",
            "Contact workspace admin to grant necessary permissions"
        ]
    ),
    "invalid_grant": (
        "OAuth token is invalid or has been revoked",
        [
            "Run 'databricks auth login --profile <profile>' to re-authenticate",
            "Check if the OAuth application consent has been revoked",
            "Verify Azure AD application permissions are configured correctly"
        ]
    ),
    "AADSTS": (
        "Azure Active Directory authentication error",
        [
            "Run 'databricks auth login --profile <profile>' to re-authenticate",
            "Check if MFA/Conditional Access policies are blocking access",
            "Verify the Azure AD tenant ID is correct",
            "Ensure the user account is not locked or disabled"
        ]
    ),
    "token": (
        "Token-related authentication issue",
        [
            "Run 'databricks auth login --profile <profile>' to get a new token",
            "Check if Personal Access Token (PAT) has expired",
            "Generate a new PAT from Databricks workspace settings",
            "Verify token has not been revoked"
        ]
    ),
    
    # Connection Errors
    "connection refused": (
        "Cannot connect to Databricks workspace",
        [
            "Verify the workspace URL is correct",
            "Check if the workspace is accessible from your network",
            "Verify VPN connection if workspace is behind firewall",
            "Check if workspace is running (not paused/terminated)"
        ]
    ),
    "timeout": (
        "Connection timed out",
        [
            "Check network connectivity to Databricks workspace",
            "Verify VPN connection if required",
            "Try again - might be temporary network issue",
            "Increase timeout with longer --timeout value"
        ]
    ),
    "name or service not known": (
        "DNS resolution failed - Cannot resolve workspace hostname",
        [
            "Verify the workspace URL is correct in your profile",
            "Check DNS settings and network connectivity",
            "Verify the workspace exists and hasn't been deleted"
        ]
    ),
    "ssl": (
        "SSL/TLS certificate error",
        [
            "Check if corporate proxy is intercepting SSL traffic",
            "Verify system certificates are up to date",
            "Contact IT if using corporate network with SSL inspection"
        ]
    ),
    
    # Bundle/Configuration Errors
    "databricks.yml": (
        "Bundle configuration file error",
        [
            "Verify databricks.yml exists in the bundle directory",
            "Check YAML syntax for errors (indentation, special characters)",
            "Validate required fields are present (bundle.name, targets)",
            "Run 'databricks bundle validate' locally to see detailed errors"
        ]
    ),
    "variable": (
        "Missing or invalid variable",
        [
            "Provide all required variables using --var key=value",
            "Check databricks.yml for required variables without defaults",
            "Verify variable values match expected format",
            "Example: --var run_as_identity=user@domain.com"
        ]
    ),
    "target": (
        "Invalid or missing deployment target",
        [
            "Verify the target exists in databricks.yml",
            "Check spelling of target name",
            "Available targets are defined under 'targets:' in databricks.yml",
            "Use -t or --target to specify correct target"
        ]
    ),
    "already exists": (
        "Resource conflict - Resource already exists",
        [
            "Use --force flag to overwrite existing resources",
            "Manually delete conflicting resources in workspace",
            "Check if another deployment is using the same resource names",
            "Verify workspace.root_path doesn't conflict with existing folders"
        ]
    ),
    "not found": (
        "Resource not found",
        [
            "Verify all referenced resources exist (clusters, warehouses, etc.)",
            "Check if the catalog/schema/table names are correct",
            "Ensure referenced notebooks/files exist in the bundle",
            "Verify the workspace path exists"
        ]
    ),
    
    # Permission/Access Errors
    "permission denied": (
        "Permission denied to access resource",
        [
            "Verify you have write permissions to the workspace path",
            "Check if the deployment path is restricted",
            "Ensure identity has permissions for referenced clusters/warehouses",
            "Contact workspace admin for necessary permissions"
        ]
    ),
    "run_as": (
        "Invalid run_as configuration",
        [
            "Verify run_as_identity is a valid user email or service principal ID",
            "For users: use email format (user@domain.com)",
            "For service principals: use UUID format",
            "Ensure the run_as identity exists in the workspace"
        ]
    ),
    "quota": (
        "Resource quota exceeded",
        [
            "Check workspace resource quotas (jobs, clusters, etc.)",
            "Delete unused resources to free up quota",
            "Contact workspace admin to increase quotas",
            "Consider using shared clusters instead of job clusters"
        ]
    ),
    
    # Workspace/State Errors
    "workspace is not available": (
        "Databricks workspace is unavailable",
        [
            "Check if workspace is running in Azure/AWS/GCP console",
            "Verify workspace hasn't been paused or terminated",
            "Wait and retry - workspace might be starting up",
            "Contact cloud admin if workspace state is unknown"
        ]
    ),
    
    # Compute/Serverless Errors
    "only serverless compute is supported": (
        "Workspace only supports serverless compute (job clusters not allowed)",
        [
            "This workspace is configured for serverless-only workloads",
            "Remove job_cluster configuration and use serverless compute",
            "Or exclude this workspace from deployment: --exclude-profiles <profile>",
            "Contact workspace admin to enable traditional compute"
        ]
    ),
    "serverless compute for workflows is not enabled": (
        "Workspace does not support serverless compute (requires job cluster)",
        [
            "This workspace requires a job cluster configuration",
            "The current configuration uses job clusters - should work",
            "Verify the spark_version and node_type_id are valid for this workspace",
            "Contact workspace admin to enable serverless if needed"
        ]
    ),
    "job_cluster_key, new_cluster, or existing_cluster_id must be specified": (
        "No compute configuration specified (serverless not available)",
        [
            "Add a job_cluster configuration to the job definition",
            "Or enable serverless compute in the workspace",
            "Use --exclude-profiles to skip this workspace",
            "Check resources/*.yml for cluster configuration"
        ]
    ),
    
    "state": (
        "Bundle state conflict",
        [
            "Run 'databricks bundle destroy' to clean up state, then redeploy",
            "Delete .databricks folder in bundle directory and retry",
            "Use --force to override state conflicts",
            "Check if previous deployment was interrupted"
        ]
    ),
    
    # CLI Errors
    "command not found": (
        "Databricks CLI not installed or not in PATH",
        [
            "Install Databricks CLI: pip install databricks-cli",
            "Or install via: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh",
            "Verify 'databricks' command is accessible in your PATH",
            "Restart terminal after installation"
        ]
    ),
    "version": (
        "Databricks CLI version incompatibility",
        [
            "Update Databricks CLI to latest version: pip install --upgrade databricks-cli",
            "DAB requires Databricks CLI v0.200.0 or later",
            "Check version with: databricks --version"
        ]
    )
}

# Default error info when no pattern matches
DEFAULT_ERROR_INFO = (
    "Unknown error occurred during deployment",
    [
        "Check the full error message in the deployment report JSON",
        "Run 'databricks bundle validate -t <target>' for detailed validation",
        "Verify all configuration settings in databricks.yml",
        "Check Databricks workspace logs for more details",
        "Try running deployment manually to see full error output"
    ]
)


def analyze_error(error_message: str, stdout: str = "", stderr: str = "") -> Tuple[str, List[str]]:
    """
    Analyze error message and return reason and suggested solutions.
    
    Args:
        error_message: The error message from the deployment
        stdout: Standard output from the command
        stderr: Standard error from the command
        
    Returns:
        Tuple of (error_reason, list_of_solutions)
    """
    # Combine all outputs for analysis
    full_output = f"{error_message} {stdout} {stderr}".lower()
    
    # Check each pattern
    for pattern, (reason, solutions) in ERROR_PATTERNS.items():
        if pattern.lower() in full_output:
            return reason, solutions
    
    # Return default if no pattern matches
    return DEFAULT_ERROR_INFO


@dataclass
class DeploymentResult:
    """Result of a single deployment attempt."""
    profile: str
    host: str
    status: DeploymentStatus
    start_time: str
    end_time: str
    duration_seconds: float
    error_message: Optional[str] = None
    error_reason: Optional[str] = None
    suggested_solutions: Optional[List[str]] = None
    stdout: Optional[str] = None
    stderr: Optional[str] = None
    
    def to_dict(self) -> dict:
        return {
            "profile": self.profile,
            "host": self.host,
            "status": self.status.value,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "duration_seconds": round(self.duration_seconds, 2),
            "error_message": self.error_message,
            "error_reason": self.error_reason,
            "suggested_solutions": self.suggested_solutions,
            "stdout": self.stdout,
            "stderr": self.stderr
        }


@dataclass
class DeploymentReport:
    """Complete deployment report."""
    report_time: str
    target: str
    bundle_path: str
    total_workspaces: int
    successful: int
    failed: int
    skipped: int
    results: List[DeploymentResult] = field(default_factory=list)
    variables: Dict[str, str] = field(default_factory=dict)
    
    def to_dict(self) -> dict:
        return {
            "report_time": self.report_time,
            "target": self.target,
            "bundle_path": self.bundle_path,
            "total_workspaces": self.total_workspaces,
            "successful": self.successful,
            "failed": self.failed,
            "skipped": self.skipped,
            "variables": self.variables,
            "results": [r.to_dict() for r in self.results]
        }


def get_databricks_config_path() -> Path:
    """Get the path to the Databricks config file."""
    if os.environ.get("DATABRICKS_CONFIG_FILE"):
        return Path(os.environ["DATABRICKS_CONFIG_FILE"])
    return Path.home() / ".databrickscfg"


def read_databricks_profiles(config_path: Path) -> Dict[str, str]:
    """
    Read all profiles from Databricks config file.
    
    Returns:
        Dictionary mapping profile name to host URL
    """
    if not config_path.exists():
        raise FileNotFoundError(f"Databricks config file not found: {config_path}")
    
    config = configparser.ConfigParser()
    config.read(config_path)
    
    profiles = {}
    for section in config.sections():
        host = config.get(section, "host", fallback=None)
        if host:
            profiles[section] = host.strip()
    
    return profiles


def run_databricks_command(
    command: List[str],
    profile: str,
    host: str,
    cwd: str,
    timeout: int = 600
) -> Tuple[int, str, str]:
    """
    Run a Databricks CLI command.
    
    Returns:
        Tuple of (return_code, stdout, stderr)
    """
    env = os.environ.copy()
    env["DATABRICKS_CONFIG_PROFILE"] = profile
    env["DATABRICKS_HOST"] = host
    
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            cwd=cwd,
            env=env,
            timeout=timeout
        )
        return result.returncode, result.stdout, result.stderr
    except subprocess.TimeoutExpired:
        return -1, "", f"Command timed out after {timeout} seconds"
    except Exception as e:
        return -1, "", str(e)


def validate_bundle(
    profile: str,
    host: str,
    target: str,
    bundle_path: str,
    variables: Dict[str, str]
) -> Tuple[bool, str, str]:
    """
    Validate the DAB bundle for a specific workspace.
    
    Returns:
        Tuple of (success, stdout, stderr)
    """
    cmd = ["databricks", "bundle", "validate", "-t", target]
    
    # Add variables
    for key, value in variables.items():
        cmd.extend(["--var", f"{key}={value}"])
    
    returncode, stdout, stderr = run_databricks_command(
        cmd, profile, host, bundle_path
    )
    
    return returncode == 0, stdout, stderr


def destroy_bundle(
    profile: str,
    host: str,
    target: str,
    bundle_path: str,
    variables: Dict[str, str]
) -> Tuple[bool, str, str]:
    """
    Destroy/clean up the DAB bundle state in a specific workspace.
    
    Returns:
        Tuple of (success, stdout, stderr)
    """
    cmd = ["databricks", "bundle", "destroy", "-t", target, "--auto-approve", "--force-lock"]
    
    # Add variables
    for key, value in variables.items():
        cmd.extend(["--var", f"{key}={value}"])
    
    returncode, stdout, stderr = run_databricks_command(
        cmd, profile, host, bundle_path
    )
    
    return returncode == 0, stdout, stderr


def deploy_bundle(
    profile: str,
    host: str,
    target: str,
    bundle_path: str,
    variables: Dict[str, str],
    force: bool = False
) -> Tuple[bool, str, str]:
    """
    Deploy the DAB bundle to a specific workspace.
    
    Returns:
        Tuple of (success, stdout, stderr)
    """
    cmd = ["databricks", "bundle", "deploy", "-t", target]
    
    if force:
        cmd.append("--force")
    
    # Add variables
    for key, value in variables.items():
        cmd.extend(["--var", f"{key}={value}"])
    
    returncode, stdout, stderr = run_databricks_command(
        cmd, profile, host, bundle_path
    )
    
    return returncode == 0, stdout, stderr


def is_state_conflict_error(error_msg: str, stdout: str = "", stderr: str = "") -> bool:
    """Check if the error is a bundle state conflict."""
    full_output = f"{error_msg} {stdout} {stderr}".lower()
    state_conflict_patterns = [
        "state", 
        "conflict", 
        "already exists", 
        "resource already",
        "terraform apply: exit status 1",
        "inconsistent",
        "error applying terraform"
    ]
    return any(pattern in full_output for pattern in state_conflict_patterns)


# =============================================================================
# DUPLICATE JOB CLEANUP
# =============================================================================

def list_jobs(profile: str, host: str) -> list:
    """List jobs in the workspace.
    
    Args:
        profile: Databricks CLI profile name
        host: Databricks workspace host URL
    
    Returns:
        List of job objects (up to 100)
    """
    env = os.environ.copy()
    env["DATABRICKS_CONFIG_PROFILE"] = profile
    env["DATABRICKS_HOST"] = host
    
    # List jobs with increased limit (--name requires exact match, so we filter client-side)
    cmd = ["databricks", "jobs", "list", "--limit", "100", "--output", "json"]
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=env,
            timeout=120  # Increased timeout for large workspaces
        )
        if result.returncode != 0:
            print(f"    [CLEANUP DEBUG] list_jobs failed: {result.stderr[:200] if result.stderr else 'No error message'}")
            return []
        
        data = json.loads(result.stdout)
        if isinstance(data, list):
            return data
        return data.get("jobs", []) if isinstance(data, dict) else []
    except subprocess.TimeoutExpired:
        print(f"    [CLEANUP DEBUG] list_jobs timed out for {profile}")
        return []
    except json.JSONDecodeError as e:
        print(f"    [CLEANUP DEBUG] JSON parse error: {e}")
        return []
    except Exception as e:
        print(f"    [CLEANUP DEBUG] list_jobs error: {e}")
        return []


def delete_job(job_id: int, profile: str, host: str) -> bool:
    """Delete a job by ID."""
    env = os.environ.copy()
    env["DATABRICKS_CONFIG_PROFILE"] = profile
    env["DATABRICKS_HOST"] = host
    
    try:
        result = subprocess.run(
            ["databricks", "jobs", "delete", str(job_id)],
            capture_output=True,
            text=True,
            env=env,
            timeout=60  # Increased timeout
        )
        if result.returncode != 0:
            print(f"    [CLEANUP DEBUG] delete_job {job_id} failed: {result.stderr[:100] if result.stderr else 'No error'}")
        return result.returncode == 0
    except subprocess.TimeoutExpired:
        print(f"    [CLEANUP DEBUG] delete_job {job_id} timed out")
        return False
    except Exception as e:
        print(f"    [CLEANUP DEBUG] delete_job {job_id} error: {e}")
        return False


def cleanup_duplicate_jobs(profile: str, host: str, job_prefix: str = "jio_infosec_dbx_") -> Tuple[int, int]:
    """
    Find and delete duplicate jobs, keeping the most recently created one.
    
    Args:
        profile: Databricks CLI profile name
        host: Databricks workspace host URL
        job_prefix: Filter jobs by name prefix (used for server-side filtering)
        
    Returns:
        Tuple of (deleted_count, failed_count)
    """
    # List all jobs (limit 100), filter by prefix client-side
    jobs = list_jobs(profile, host)
    
    if not jobs:
        print(f"    [CLEANUP DEBUG] No jobs returned from API for {profile}")
        return 0, 0
    
    print(f"    [CLEANUP DEBUG] Found {len(jobs)} total jobs in workspace")
    
    # Group jobs by name
    name_to_jobs = defaultdict(list)
    for job in jobs:
        # Job name can be in settings.name or directly in name field
        job_name = job.get("settings", {}).get("name", "") or job.get("name", "")
        job_id = job.get("job_id")
        created_time = job.get("created_time", 0)
        
        # Debug: show job structure for first job
        if len(name_to_jobs) == 0 and job_name:
            print(f"    [CLEANUP DEBUG] Sample job structure - name: '{job_name}', job_id: {job_id}")
        
        # Filter by prefix (client-side validation since API --name does substring match)
        if job_prefix and not job_name.startswith(job_prefix):
            continue
        
        if job_name and job_id:
            name_to_jobs[job_name].append({
                "job_id": job_id,
                "created_time": created_time,
                "name": job_name
            })
    
    # Count duplicates
    duplicate_groups = {name: jobs for name, jobs in name_to_jobs.items() if len(jobs) > 1}
    total_duplicates = sum(len(jobs) - 1 for jobs in duplicate_groups.values())
    
    print(f"    [CLEANUP DEBUG] Found {len(name_to_jobs)} unique job names, {len(duplicate_groups)} with duplicates ({total_duplicates} to delete)")
    
    if duplicate_groups:
        for name, jobs in duplicate_groups.items():
            print(f"    [CLEANUP DEBUG] '{name}' has {len(jobs)} copies")
    
    # Find and delete duplicates
    deleted = 0
    failed = 0
    
    for job_name, job_list in name_to_jobs.items():
        if len(job_list) <= 1:
            continue  # No duplicates
        
        # Sort by created_time descending (newest first)
        job_list.sort(key=lambda x: x["created_time"], reverse=True)
        
        print(f"    Keeping newest: {job_list[0]['job_id']} ({job_name}), deleting {len(job_list)-1} older copies")
        
        # Delete all except the newest (first one)
        for job in job_list[1:]:
            if delete_job(job["job_id"], profile, host):
                print(f"    ✓ Deleted duplicate job: {job['job_id']} ({job_name})")
                deleted += 1
            else:
                print(f"    ✗ Failed to delete: {job['job_id']} ({job_name})")
                failed += 1
    
    return deleted, failed


def deploy_to_workspace(
    profile: str,
    host: str,
    target: str,
    bundle_path: str,
    variables: Dict[str, str],
    dry_run: bool = False,
    skip_validation: bool = False,
    force: bool = False
) -> DeploymentResult:
    """
    Deploy DAB to a single workspace.
    
    Automatically detects state conflicts and retries with destroy.
    
    Returns:
        DeploymentResult with status and details
    """
    start_time = datetime.now()
    start_time_str = start_time.isoformat()
    
    print(f"\n{'='*60}")
    print(f"Deploying to: {profile}")
    print(f"Host: {host}")
    print(f"Target: {target}")
    print(f"{'='*60}")
    
    # Dry run - skip actual deployment
    if dry_run:
        print(f"  [DRY RUN] Would deploy to {profile}")
        end_time = datetime.now()
        return DeploymentResult(
            profile=profile,
            host=host,
            status=DeploymentStatus.SKIPPED,
            start_time=start_time_str,
            end_time=end_time.isoformat(),
            duration_seconds=(end_time - start_time).total_seconds(),
            error_message="Dry run - deployment skipped"
        )
    
    # Calculate initial steps
    total_steps = 2 if not skip_validation else 1
    current_step = 0
    
    # Step: Validate (optional)
    if not skip_validation:
        current_step += 1
        print(f"  [{current_step}/{total_steps}] Validating bundle...")
        valid, stdout, stderr = validate_bundle(
            profile, host, target, bundle_path, variables
        )
        
        if not valid:
            end_time = datetime.now()
            error_msg = stderr or stdout or "Validation failed with unknown error"
            error_reason, solutions = analyze_error(error_msg, stdout, stderr)
            print(f"  ✗ Validation failed: {error_msg[:200]}")
            print(f"    Reason: {error_reason}")
            return DeploymentResult(
                profile=profile,
                host=host,
                status=DeploymentStatus.VALIDATION_FAILED,
                start_time=start_time_str,
                end_time=end_time.isoformat(),
                duration_seconds=(end_time - start_time).total_seconds(),
                error_message=error_msg,
                error_reason=error_reason,
                suggested_solutions=solutions,
                stdout=stdout,
                stderr=stderr
            )
        print(f"  ✓ Validation passed")
    
    # Step: Deploy
    current_step += 1
    print(f"  [{current_step}/{total_steps}] Deploying bundle...")
    
    success, stdout, stderr = deploy_bundle(
        profile, host, target, bundle_path, variables, force
    )
    
    # Check if deployment failed due to state conflict - auto retry with destroy
    if not success:
        error_msg = stderr or stdout or ""
        if is_state_conflict_error(error_msg, stdout, stderr):
            print(f" {error_msg}! Destroying and retrying...")
            
            # Destroy the bundle
            print(f"  [RETRY 1/2] Destroying existing bundle state...")
            destroy_success, destroy_stdout, destroy_stderr = destroy_bundle(
                profile, host, target, bundle_path, variables
            )
            
            if destroy_success:
                print(f"  ✓ Bundle destroyed successfully")
            else:
                error_preview = (destroy_stderr or destroy_stdout or "")[:100]
                print(f"  ⚠ Destroy warning (continuing): {error_preview}")
            
            # Wait for resources to be fully deleted from Databricks
            print(f"  [RETRY] Waiting 30 seconds for cleanup to complete...")
            time.sleep(30)
            
            # Retry deployment
            print(f"  [RETRY 2/2] Retrying deployment...")
            success, stdout, stderr = deploy_bundle(
                profile, host, target, bundle_path, variables, force
            )
    
    end_time = datetime.now()
    duration = (end_time - start_time).total_seconds()
    
    if success:
        print(f"  ✓ Deployment successful ({duration:.1f}s)")
        
        # Cleanup duplicate jobs after successful deployment
        print(f"  [CLEANUP] Checking for duplicate jobs...")
        deleted, failed = cleanup_duplicate_jobs(profile, host, job_prefix="jio_infosec_dbx_")
        if deleted > 0:
            print(f"  ✓ Cleanup complete: {deleted} duplicate(s) removed")
        elif failed > 0:
            print(f"  ⚠ Cleanup: {failed} deletion(s) failed")
        else:
            print(f"  ✓ No duplicates found")
        
        return DeploymentResult(
            profile=profile,
            host=host,
            status=DeploymentStatus.SUCCESS,
            start_time=start_time_str,
            end_time=end_time.isoformat(),
            duration_seconds=duration,
            stdout=stdout,
            stderr=stderr
        )
    else:
        error_msg = stderr or stdout or "Deployment failed with unknown error"
        error_reason, solutions = analyze_error(error_msg, stdout, stderr)
        print(f"  ✗ Deployment failed: {error_msg[:200]}")
        print(f"    Reason: {error_reason}")
        return DeploymentResult(
            profile=profile,
            host=host,
            status=DeploymentStatus.FAILED,
            start_time=start_time_str,
            end_time=end_time.isoformat(),
            duration_seconds=duration,
            error_message=error_msg,
            error_reason=error_reason,
            suggested_solutions=solutions,
            stdout=stdout,
            stderr=stderr
        )


def deploy_to_all_workspaces(
    profiles: Dict[str, str],
    target: str,
    bundle_path: str,
    variables: Dict[str, str],
    dry_run: bool = False,
    parallel: bool = False,
    max_workers: int = 3,
    skip_validation: bool = False,
    force: bool = False
) -> DeploymentReport:
    """
    Deploy DAB to all specified workspaces.
    
    Returns:
        DeploymentReport with all results
    """
    results = []
    
    if parallel and not dry_run:
        print(f"\nDeploying to {len(profiles)} workspaces in parallel (max workers: {max_workers})")
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {}
            for profile, host in profiles.items():
                # Auto-set workspace_name from profile if not provided
                profile_vars = variables.copy()
                if not profile_vars.get("workspace_name"):
                    profile_vars["workspace_name"] = profile
                
                futures[executor.submit(
                    deploy_to_workspace,
                    profile, host, target, bundle_path, profile_vars,
                    dry_run, skip_validation, force
                )] = profile
            
            for future in as_completed(futures):
                profile = futures[future]
                try:
                    result = future.result()
                    results.append(result)
                except Exception as e:
                    error_msg = str(e)
                    error_reason, solutions = analyze_error(error_msg)
                    results.append(DeploymentResult(
                        profile=profile,
                        host=profiles[profile],
                        status=DeploymentStatus.FAILED,
                        start_time=datetime.now().isoformat(),
                        end_time=datetime.now().isoformat(),
                        duration_seconds=0,
                        error_message=error_msg,
                        error_reason=error_reason,
                        suggested_solutions=solutions
                    ))
    else:
        print(f"\nDeploying to {len(profiles)} workspaces sequentially")
        
        for profile, host in profiles.items():
            # Auto-set workspace_name from profile if not provided
            profile_vars = variables.copy()
            if not profile_vars.get("workspace_name"):
                profile_vars["workspace_name"] = profile
            
            result = deploy_to_workspace(
                profile, host, target, bundle_path, profile_vars,
                dry_run, skip_validation, force
            )
            results.append(result)
    
    # Create report
    successful = sum(1 for r in results if r.status == DeploymentStatus.SUCCESS)
    failed = sum(1 for r in results if r.status in [DeploymentStatus.FAILED, DeploymentStatus.VALIDATION_FAILED])
    skipped = sum(1 for r in results if r.status == DeploymentStatus.SKIPPED)
    
    report = DeploymentReport(
        report_time=datetime.now().isoformat(),
        target=target,
        bundle_path=bundle_path,
        total_workspaces=len(profiles),
        successful=successful,
        failed=failed,
        skipped=skipped,
        results=results,
        variables=variables
    )
    
    return report


def print_report(report: DeploymentReport) -> None:
    """Print deployment report to console."""
    print("\n")
    print("=" * 70)
    print("  DEPLOYMENT REPORT")
    print("=" * 70)
    print(f"  Report Time:      {report.report_time}")
    print(f"  Target:           {report.target}")
    print(f"  Bundle Path:      {report.bundle_path}")
    print(f"  Total Workspaces: {report.total_workspaces}")
    print("-" * 70)
    print(f"  ✓ Successful:     {report.successful}")
    print(f"  ✗ Failed:         {report.failed}")
    print(f"  ○ Skipped:        {report.skipped}")
    print("=" * 70)
    
    if report.variables:
        print("\n  Variables:")
        for key, value in report.variables.items():
            print(f"    {key}: {value}")
    
    # Detailed results
    print("\n  Detailed Results:")
    print("-" * 70)
    print(f"  {'#':<4} {'Profile':<30} {'Status':<18} {'Duration':<10}")
    print("-" * 70)
    
    for i, result in enumerate(report.results, 1):
        status_icon = {
            DeploymentStatus.SUCCESS: "✓",
            DeploymentStatus.FAILED: "✗",
            DeploymentStatus.SKIPPED: "○",
            DeploymentStatus.VALIDATION_FAILED: "✗"
        }.get(result.status, "?")
        
        duration = f"{result.duration_seconds:.1f}s"
        print(f"  {i:<4} {result.profile:<30} {status_icon} {result.status.value:<15} {duration:<10}")
        
        if result.error_message:
            # Truncate long error messages
            error = result.error_message[:100].replace('\n', ' ')
            if len(result.error_message) > 100:
                error += "..."
            print(f"       Error: {error}")
    
    print("=" * 70)
    
    # Summary
    if report.failed > 0:
        print(f"\n  ⚠️  {report.failed} deployment(s) failed!")
        
        # Detailed failure analysis
        print("\n" + "=" * 70)
        print("  FAILURE ANALYSIS")
        print("=" * 70)
        
        for result in report.results:
            if result.status in [DeploymentStatus.FAILED, DeploymentStatus.VALIDATION_FAILED]:
                print(f"\n  ┌─ {result.profile}")
                print(f"  │  Host: {result.host}")
                print(f"  │  Status: {result.status.value}")
                print(f"  │")
                
                # Error reason
                if result.error_reason:
                    print(f"  │  ❌ REASON: {result.error_reason}")
                
                # Raw error (truncated)
                if result.error_message:
                    error_preview = result.error_message[:150].replace('\n', ' ')
                    if len(result.error_message) > 150:
                        error_preview += "..."
                    print(f"  │")
                    print(f"  │  Error Details: {error_preview}")
                
                # Suggested solutions
                if result.suggested_solutions:
                    print(f"  │")
                    print(f"  │  💡 SUGGESTED SOLUTIONS:")
                    for i, solution in enumerate(result.suggested_solutions, 1):
                        print(f"  │     {i}. {solution}")
                
                print(f"  └{'─' * 68}")
        
        print()
    else:
        print(f"\n  ✓ All deployments successful!")
    
    print()


def save_report(report: DeploymentReport, output_path: Path) -> None:
    """Save deployment report to JSON file."""
    # Ensure parent directory exists
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, 'w') as f:
        json.dump(report.to_dict(), f, indent=2)
    print(f"Report saved to: {output_path}")


def cleanup_old_reports(reports_dir: Path, max_age_days: int = 30) -> int:
    """
    Clean up deployment reports older than specified days.
    
    Args:
        reports_dir: Directory containing report files
        max_age_days: Maximum age in days before reports are deleted (default: 30)
        
    Returns:
        Number of reports deleted
    """
    if not reports_dir.exists():
        return 0
    
    deleted_count = 0
    now = datetime.now()
    
    # Find all deployment report files
    report_pattern = "deployment_report_*.json"
    
    for report_file in reports_dir.glob(report_pattern):
        try:
            # Get file modification time
            file_mtime = datetime.fromtimestamp(report_file.stat().st_mtime)
            age_days = (now - file_mtime).days
            
            if age_days > max_age_days:
                report_file.unlink()
                deleted_count += 1
                print(f"  Deleted old report: {report_file.name} (age: {age_days} days)")
        except Exception as e:
            print(f"  Warning: Could not delete {report_file.name}: {e}")
    
    return deleted_count


def parse_variables(var_args: List[str]) -> Dict[str, str]:
    """Parse variable arguments in format key=value."""
    variables = {}
    if var_args:
        for var in var_args:
            if '=' in var:
                key, value = var.split('=', 1)
                variables[key] = value
            else:
                print(f"Warning: Invalid variable format '{var}', expected key=value")
    return variables


def main():
    parser = argparse.ArgumentParser(
        description="Deploy Databricks Asset Bundle (DAB) to all available workspaces",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  Deploy to all workspaces:
    python deploy_to_all_workspaces.py
    
  Dry run (preview without deploying):
    python deploy_to_all_workspaces.py --dry-run
    
  Deploy with variables:
    python deploy_to_all_workspaces.py --var run_as_identity=user@domain.com
    
  Deploy to specific profiles only:
    python deploy_to_all_workspaces.py --profiles adb-123,adb-456
    
  Parallel deployment:
    python deploy_to_all_workspaces.py --parallel --max-workers 3

Note: State conflicts are automatically handled (destroy & retry).
        """
    )
    
    parser.add_argument(
        "--target", "-t",
        default="prod",
        help="Deployment target (default: prod)"
    )
    parser.add_argument(
        "--bundle-path", "-b",
        help="Path to the DAB bundle directory (default: parent of script directory)"
    )
    parser.add_argument(
        "--dry-run", "-d",
        action="store_true",
        help="Preview deployments without actually deploying"
    )
    parser.add_argument(
        "--parallel", "-p",
        action="store_true",
        help="Deploy to workspaces in parallel"
    )
    parser.add_argument(
        "--max-workers", "-w",
        type=int,
        default=3,
        help="Maximum parallel workers (default: 3)"
    )
    parser.add_argument(
        "--profiles",
        help="Comma-separated list of profiles to deploy to (default: all)"
    )
    parser.add_argument(
        "--exclude-profiles",
        help="Comma-separated list of profiles to exclude"
    )
    parser.add_argument(
        "--var",
        action="append",
        dest="variables",
        help="Variable in format key=value (can be specified multiple times)"
    )
    parser.add_argument(
        "--skip-validation",
        action="store_true",
        help="Skip bundle validation before deployment"
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force deployment even if there are conflicts"
    )
    parser.add_argument(
        "--output", "-o",
        help="Output path for JSON report"
    )
    parser.add_argument(
        "--config-file",
        help="Path to Databricks config file (default: ~/.databrickscfg)"
    )
    parser.add_argument(
        "--retention-days",
        type=int,
        default=30,
        help="Number of days to retain old reports (default: 30)"
    )
    parser.add_argument(
        "--no-cleanup",
        action="store_true",
        help="Skip cleanup of old reports"
    )
    parser.add_argument(
        "--yes", "-y",
        action="store_true",
        help="Skip confirmation prompt"
    )
    parser.add_argument(
        "--skip-wheel-build",
        action="store_true",
        help="Skip building the protected wheel (assumes wheel already exists)"
    )
    
    args = parser.parse_args()
    
    # Determine bundle path
    script_dir = Path(__file__).parent.resolve()
    bundle_path = Path(args.bundle_path) if args.bundle_path else script_dir.parent
    
    if not bundle_path.exists():
        print(f"Error: Bundle path does not exist: {bundle_path}")
        sys.exit(1)
    
    # Check for databricks.yml
    if not (bundle_path / "databricks.yml").exists():
        print(f"Error: No databricks.yml found in: {bundle_path}")
        sys.exit(1)
    
    # Get config file path
    config_path = Path(args.config_file) if args.config_file else get_databricks_config_path()
    
    print("=" * 70)
    print("  DATABRICKS ASSET BUNDLE - MULTI-WORKSPACE DEPLOYMENT")
    print("=" * 70)
    print(f"  Config File:   {config_path}")
    print(f"  Bundle Path:   {bundle_path}")
    print(f"  Target:        {args.target}")
    print(f"  Dry Run:       {args.dry_run}")
    print(f"  Parallel:      {args.parallel}")
    print("=" * 70)
    
    # Read profiles
    try:
        all_profiles = read_databricks_profiles(config_path)
    except FileNotFoundError as e:
        print(f"Error: {e}")
        sys.exit(1)
    
    if not all_profiles:
        print("Error: No profiles found in Databricks config file")
        sys.exit(1)
    
    # Filter profiles if specified
    profiles = all_profiles.copy()
    
    if args.profiles:
        include_list = [p.strip() for p in args.profiles.split(',')]
        profiles = {k: v for k, v in profiles.items() if k in include_list}
        
        # Check for missing profiles
        missing = set(include_list) - set(profiles.keys())
        if missing:
            print(f"Warning: Profiles not found: {', '.join(missing)}")
    
    if args.exclude_profiles:
        exclude_list = [p.strip() for p in args.exclude_profiles.split(',')]
        profiles = {k: v for k, v in profiles.items() if k not in exclude_list}
    
    if not profiles:
        print("Error: No profiles selected for deployment")
        sys.exit(1)
    
    # Display selected profiles
    print(f"\nSelected Workspaces ({len(profiles)}):")
    print("-" * 70)
    print(f"  {'#':<4} {'Profile':<30} {'Host':<35}")
    print("-" * 70)
    for i, (profile, host) in enumerate(profiles.items(), 1):
        host_display = host[:32] + "..." if len(host) > 35 else host
        print(f"  {i:<4} {profile:<30} {host_display:<35}")
    print("-" * 70)
    
    # Parse variables
    variables = parse_variables(args.variables)
    
    if variables:
        print("\nVariables:")
        for key, value in variables.items():
            print(f"  {key}: {value}")
    
    # Confirm deployment (unless dry run or --yes flag)
    if not args.dry_run and not args.yes:
        print(f"\n⚠️  This will deploy to {len(profiles)} workspace(s).")
        print("   ℹ️  State conflicts will be auto-resolved (destroy & retry)")
        confirm = input("Continue? (yes/no): ").strip().lower()
        if confirm not in ['yes', 'y']:
            print("Deployment cancelled.")
            sys.exit(0)
    
    # Build protected wheel (unless skipped or dry run)
    if not args.skip_wheel_build and not args.dry_run:
        if not build_protected_wheel(str(bundle_path)):
            print("\n✗ Wheel build failed. Deployment aborted.")
            print("  Use --skip-wheel-build to skip this step if wheel already exists.")
            sys.exit(1)
    elif args.skip_wheel_build:
        print("\n  Skipping wheel build (--skip-wheel-build)")
    
    # Run deployments
    report = deploy_to_all_workspaces(
        profiles=profiles,
        target=args.target,
        bundle_path=str(bundle_path),
        variables=variables,
        dry_run=args.dry_run,
        parallel=args.parallel,
        max_workers=args.max_workers,
        skip_validation=args.skip_validation,
        force=args.force
    )
    
    # Print report
    print_report(report)
    
    # Determine report save location (scripts directory by default)
    if args.output:
        report_path = Path(args.output)
    else:
        # Auto-save report to reports directory (outside of DAB bundle)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        reports_dir = bundle_path / "reports"
        reports_dir.mkdir(exist_ok=True)
        report_path = reports_dir / f"deployment_report_{timestamp}.json"
    
    # Save the report
    save_report(report, report_path)
    
    # Clean up old reports (unless disabled)
    if not args.no_cleanup:
        print(f"\nCleaning up reports older than {args.retention_days} days...")
        deleted = cleanup_old_reports(report_path.parent, max_age_days=args.retention_days)
        if deleted > 0:
            print(f"  Cleaned up {deleted} old report(s)")
        else:
            print("  No old reports to clean up")
    
    # Exit with error code if any failures
    if report.failed > 0:
        sys.exit(1)
    
    sys.exit(0)


if __name__ == "__main__":
    main()
