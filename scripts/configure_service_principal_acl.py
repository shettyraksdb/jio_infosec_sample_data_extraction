#!/usr/bin/env python3
"""
Configure Databricks Service Principal ACL permissions.

This script automates:
1. Granting "Workspace access" entitlement to the service principal
2. Granting "Allow unrestricted cluster creation" permission
3. Creating workspace folder if not exists and granting CAN_MANAGE permission to the service principal

Usage:
    # Interactive mode (prompts for all values)
    python configure_service_principal_acl.py

    # With command line arguments (single profile)
    python configure_service_principal_acl.py \
        --profile adb-workspace-dev \
        --service-principal-id <SP_APPLICATION_ID>

    # Run on ALL available profiles
    python configure_service_principal_acl.py \
        --all-profiles \
        --service-principal-id <SP_APPLICATION_ID>

    # Run on specific profiles (comma-separated)
    python configure_service_principal_acl.py \
        --profiles adb-workspace-dev,adb-123456 \
        --service-principal-id <SP_APPLICATION_ID>

    # Parallel execution across all profiles
    python configure_service_principal_acl.py \
        --all-profiles \
        --parallel \
        --max-workers 5 \
        --service-principal-id <SP_APPLICATION_ID>

    # Skip specific steps
    python configure_service_principal_acl.py --skip-workspace-access --skip-cluster-creation --skip-folder-permission
"""

import argparse
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from pathlib import Path
from threading import Lock
from typing import Dict, List, Optional, Tuple


class ConfigStatus(str, Enum):
    """Status of configuration for a profile."""
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    PARTIAL = "PARTIAL"


@dataclass
class ProfileResult:
    """Result of configuration for a single profile."""
    profile: str
    status: ConfigStatus
    workspace_access: Optional[bool] = None
    cluster_creation: Optional[bool] = None
    folder_permission: Optional[bool] = None
    error_message: Optional[str] = None
    duration_seconds: float = 0.0
    
    def to_dict(self) -> Dict:
        return {
            "profile": self.profile,
            "status": self.status.value,
            "workspace_access": self.workspace_access,
            "cluster_creation": self.cluster_creation,
            "folder_permission": self.folder_permission,
            "error_message": self.error_message,
            "duration_seconds": self.duration_seconds
        }


# Thread-safe print lock
print_lock = Lock()


# =============================================================================
# UTILITY FUNCTIONS
# =============================================================================

def run_databricks_cli(args: List[str], profile: Optional[str] = None, 
                       capture_output: bool = True, verbose: bool = True) -> Tuple[int, str, str]:
    """Run a Databricks CLI command."""
    cmd = ["databricks"] + args
    if profile:
        cmd.extend(["--profile", profile])
    
    if verbose:
        with print_lock:
            print(f"  Running: {' '.join(cmd)}")
    
    result = subprocess.run(cmd, capture_output=capture_output, text=True)
    return result.returncode, result.stdout, result.stderr


def print_header(title: str, profile: Optional[str] = None):
    """Print a section header."""
    prefix = f"[{profile}] " if profile else ""
    with print_lock:
        print(f"\n{'=' * 70}")
        print(f" {prefix}{title}")
        print('=' * 70)


def print_info(message: str, profile: Optional[str] = None):
    """Print an info message."""
    prefix = f"[{profile}] " if profile else ""
    with print_lock:
        print(f"  {prefix}[INFO] {message}")


def print_success(message: str, profile: Optional[str] = None):
    """Print a success message."""
    prefix = f"[{profile}] " if profile else ""
    with print_lock:
        print(f"  {prefix}[OK] {message}")


def print_warning(message: str, profile: Optional[str] = None):
    """Print a warning message."""
    prefix = f"[{profile}] " if profile else ""
    with print_lock:
        print(f"  {prefix}[WARN] {message}")


def print_error(message: str, profile: Optional[str] = None):
    """Print an error message."""
    prefix = f"[{profile}] " if profile else ""
    with print_lock:
        print(f"  {prefix}[ERROR] {message}")


def interactive_prompt(prompt: str, default: Optional[str] = None) -> str:
    """Prompt user for input with optional default."""
    if default:
        user_input = input(f"{prompt} [{default}]: ").strip()
        return user_input if user_input else default
    return input(f"{prompt}: ").strip()


def get_project_root() -> Path:
    """Get the project root directory."""
    script_dir = Path(__file__).parent
    return script_dir.parent


def get_available_profiles() -> List[str]:
    """Get list of available Databricks profiles from ~/.databrickscfg."""
    config_path = Path.home() / ".databrickscfg"
    profiles = []
    
    if config_path.exists():
        with open(config_path, 'r') as f:
            for line in f:
                line = line.strip()
                if line.startswith('[') and line.endswith(']'):
                    profile = line[1:-1]
                    if profile != 'DEFAULT':
                        profiles.append(profile)
    
    return profiles


# =============================================================================
# STEP 1: GRANT WORKSPACE ACCESS
# =============================================================================

def get_service_principal_workspace_id(
    application_id: str,
    profile: Optional[str] = None,
    verbose: bool = False
) -> Optional[str]:
    """Get the workspace-level ID for a service principal by its application ID."""
    args = ["service-principals", "list", "--output", "json"]
    returncode, stdout, stderr = run_databricks_cli(args, profile, verbose=verbose)
    
    if returncode == 0 and stdout:
        try:
            result = json.loads(stdout)
            sp_list = result if isinstance(result, list) else result.get('Resources', [])
            
            for sp in sp_list:
                if sp.get('applicationId') == application_id:
                    return sp.get('id')
                if sp.get('displayName') == application_id:
                    return sp.get('id')
        except json.JSONDecodeError:
            pass
    return None


def grant_workspace_access(
    service_principal_id: str,
    profile: Optional[str] = None,
    verbose: bool = True
) -> bool:
    """Grant 'Workspace access' entitlement to a service principal."""
    if verbose:
        print_header("Step 1: Grant Workspace Access", profile)
        print_info(f"Service Principal Application ID: {service_principal_id}", profile)
    
    # Get the workspace-level service principal ID
    if verbose:
        print_info("Looking up service principal in workspace...", profile)
    
    workspace_sp_id = get_service_principal_workspace_id(service_principal_id, profile, verbose=False)
    
    if not workspace_sp_id:
        if verbose:
            print_warning(f"Service principal not found in workspace.", profile)
            print_info("The SP may need to be added to the workspace first via Azure AD or Account Console.", profile)
        return False
    
    if verbose:
        print_info(f"Found workspace SP ID: {workspace_sp_id}", profile)
    
    # Grant workspace-access entitlement via SCIM PATCH
    entitlement_payload = {
        "Operations": [
            {
                "op": "add",
                "path": "entitlements",
                "value": [{"value": "workspace-access"}]
            }
        ],
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"]
    }
    
    args = ["service-principals", "patch", workspace_sp_id, "--json", json.dumps(entitlement_payload)]
    returncode, stdout, stderr = run_databricks_cli(args, profile, verbose=verbose)
    
    if returncode == 0:
        if verbose:
            print_success("Workspace access entitlement added", profile)
        return True
    elif "already" in stderr.lower() or "exists" in stderr.lower():
        if verbose:
            print_warning("Workspace access entitlement may already exist", profile)
        return True
    else:
        if verbose:
            print_error(f"Failed to grant workspace access", profile)
            print_error(f"  stderr: {stderr}", profile)
        return False


# =============================================================================
# STEP 2: GRANT UNRESTRICTED CLUSTER CREATION
# =============================================================================

def grant_unrestricted_cluster_creation(
    service_principal_id: str,
    profile: Optional[str] = None,
    verbose: bool = True
) -> bool:
    """Grant 'Allow unrestricted cluster creation' permission to a service principal."""
    if verbose:
        print_header("Step 2: Grant Unrestricted Cluster Creation", profile)
        print_info(f"Service Principal Application ID: {service_principal_id}", profile)
    
    # Get the workspace-level service principal ID
    if verbose:
        print_info("Looking up service principal in workspace...", profile)
    
    workspace_sp_id = get_service_principal_workspace_id(service_principal_id, profile, verbose=False)
    
    if not workspace_sp_id:
        if verbose:
            print_warning(f"Service principal not found in workspace. It may need to be added first.", profile)
            print_info("Skipping cluster creation entitlement (SP may get it via group membership)", profile)
        return True
    
    if verbose:
        print_info(f"Found workspace SP ID: {workspace_sp_id}", profile)
    
    # Grant using service principal entitlements via SCIM PATCH
    entitlement_payload = {
        "Operations": [
            {
                "op": "add",
                "path": "entitlements",
                "value": [{"value": "allow-cluster-create"}]
            }
        ],
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"]
    }
    
    args = ["service-principals", "patch", workspace_sp_id, "--json", json.dumps(entitlement_payload)]
    returncode, stdout, stderr = run_databricks_cli(args, profile, verbose=verbose)
    
    if returncode == 0:
        if verbose:
            print_success("Unrestricted cluster creation entitlement added", profile)
        return True
    elif "already" in stderr.lower() or "exists" in stderr.lower():
        if verbose:
            print_warning("Entitlement may already exist", profile)
        return True
    else:
        if verbose:
            print_error(f"Failed to grant cluster creation permission", profile)
            print_error(f"  stderr: {stderr}", profile)
        return False


# =============================================================================
# STEP 3: GRANT WORKSPACE FOLDER PERMISSION
# =============================================================================

def create_workspace_folder(
    folder_path: str,
    profile: Optional[str] = None,
    verbose: bool = True
) -> bool:
    """Create a workspace folder if it doesn't exist."""
    if verbose:
        print_info(f"Checking/creating folder: {folder_path}", profile)
    
    check_args = ["workspace", "get-status", folder_path]
    returncode, stdout, stderr = run_databricks_cli(check_args, profile, verbose=False)
    
    if returncode == 0:
        if verbose:
            print_info(f"Folder already exists: {folder_path}", profile)
        return True
    
    create_args = ["workspace", "mkdirs", folder_path]
    returncode, stdout, stderr = run_databricks_cli(create_args, profile, verbose=verbose)
    
    if returncode == 0:
        if verbose:
            print_success(f"Folder created successfully: {folder_path}", profile)
        return True
    else:
        if "already exists" in stderr.lower() or "ALREADY_EXISTS" in stderr:
            if verbose:
                print_info(f"Folder already exists: {folder_path}", profile)
            return True
        if verbose:
            print_error(f"Failed to create folder: {folder_path}", profile)
            print_error(f"  stderr: {stderr}", profile)
        return False


def get_workspace_object_id(
    folder_path: str,
    profile: Optional[str] = None,
    verbose: bool = False
) -> Optional[str]:
    """Get the object ID for a workspace folder."""
    args = ["workspace", "get-status", folder_path, "--output", "json"]
    returncode, stdout, stderr = run_databricks_cli(args, profile, verbose=verbose)
    
    if returncode == 0 and stdout:
        try:
            result = json.loads(stdout)
            return str(result.get('object_id'))
        except (json.JSONDecodeError, TypeError):
            pass
    return None


def grant_workspace_folder_permission(
    folder_path: str,
    service_principal_id: str,
    permission_level: str = "CAN_MANAGE",
    profile: Optional[str] = None,
    create_if_not_exists: bool = True,
    verbose: bool = True
) -> bool:
    """Grant permission on a workspace folder to a service principal."""
    if verbose:
        print_header("Step 3: Grant Workspace Folder Permission", profile)
        print_info(f"Folder Path: {folder_path}", profile)
        print_info(f"Service Principal: {service_principal_id}", profile)
        print_info(f"Permission Level: {permission_level}", profile)
    
    if create_if_not_exists:
        if not create_workspace_folder(folder_path, profile, verbose):
            if verbose:
                print_error(f"Failed to create folder, cannot set permissions", profile)
            return False
    
    if verbose:
        print_info("Getting folder object ID...", profile)
    
    object_id = get_workspace_object_id(folder_path, profile, verbose=False)
    
    if not object_id:
        if verbose:
            print_error(f"Could not get object ID for folder: {folder_path}", profile)
        return False
    
    if verbose:
        print_info(f"Folder object ID: {object_id}", profile)
    
    acl_payload = {
        "access_control_list": [
            {
                "service_principal_name": service_principal_id,
                "permission_level": permission_level
            }
        ]
    }
    
    args = ["workspace", "set-permissions", "directories", object_id, "--json", json.dumps(acl_payload)]
    returncode, stdout, stderr = run_databricks_cli(args, profile, verbose=verbose)
    
    if returncode == 0:
        if verbose:
            print_success(f"Folder permission granted successfully", profile)
        return True
    else:
        if "already" in stderr.lower():
            if verbose:
                print_warning(f"Permission may already exist", profile)
            return True
        if verbose:
            print_error(f"Failed to grant folder permission", profile)
            print_error(f"  stderr: {stderr}", profile)
        return False


# =============================================================================
# MULTI-PROFILE EXECUTION
# =============================================================================

def configure_single_profile(
    profile: str,
    sp_id: str,
    skip_workspace_access: bool = False,
    skip_cluster_creation: bool = False,
    skip_folder_permission: bool = False,
    workspace_folder: str = "/Workspace/Jio_Infosec_Remote_Jobs_DO_NOT_DELETE",
    folder_permission_level: str = "CAN_MANAGE",
    dry_run: bool = False,
    verbose: bool = True
) -> ProfileResult:
    """Configure ACL for a single profile."""
    start_time = time.time()
    result = ProfileResult(profile=profile, status=ConfigStatus.SUCCESS)
    
    if verbose:
        print_header(f"Configuring Profile: {profile}", profile)
    
    try:
        # Step 1: Grant Workspace Access
        if not skip_workspace_access:
            if sp_id:
                if not dry_run:
                    if verbose:
                        print_info("Granting workspace access...", profile)
                    
                    success = grant_workspace_access(
                        service_principal_id=sp_id,
                        profile=profile,
                        verbose=False
                    )
                    
                    if success:
                        result.workspace_access = True
                        if verbose:
                            print_success("Workspace access granted", profile)
                    else:
                        result.workspace_access = False
                        result.status = ConfigStatus.PARTIAL
                        if verbose:
                            print_error("Failed to grant workspace access", profile)
                else:
                    if verbose:
                        print_info(f"[DRY RUN] Would grant workspace access to SP {sp_id}", profile)
                    result.workspace_access = True
            else:
                if verbose:
                    print_warning("Skipping workspace access: missing sp_id", profile)
        
        # Step 2: Grant Unrestricted Cluster Creation
        if not skip_cluster_creation:
            if sp_id:
                if not dry_run:
                    if verbose:
                        print_info("Granting unrestricted cluster creation...", profile)
                    
                    success = grant_unrestricted_cluster_creation(
                        service_principal_id=sp_id,
                        profile=profile,
                        verbose=False
                    )
                    
                    if success:
                        result.cluster_creation = True
                        if verbose:
                            print_success("Unrestricted cluster creation granted", profile)
                    else:
                        result.cluster_creation = False
                        result.status = ConfigStatus.PARTIAL
                        if verbose:
                            print_error("Failed to grant cluster creation", profile)
                else:
                    if verbose:
                        print_info(f"[DRY RUN] Would grant unrestricted cluster creation to SP {sp_id}", profile)
                    result.cluster_creation = True
            else:
                if verbose:
                    print_warning("Skipping cluster creation: missing sp_id", profile)
        
        # Step 3: Grant Workspace Folder Permission
        if not skip_folder_permission:
            if workspace_folder and sp_id:
                if not dry_run:
                    if verbose:
                        print_info(f"Granting {folder_permission_level} on folder: {workspace_folder}", profile)
                    
                    success = grant_workspace_folder_permission(
                        folder_path=workspace_folder,
                        service_principal_id=sp_id,
                        permission_level=folder_permission_level,
                        profile=profile,
                        verbose=False
                    )
                    
                    if success:
                        result.folder_permission = True
                        if verbose:
                            print_success(f"Folder permission granted", profile)
                    else:
                        result.folder_permission = False
                        result.status = ConfigStatus.PARTIAL
                        if verbose:
                            print_error(f"Failed to grant folder permission", profile)
                else:
                    if verbose:
                        print_info(f"[DRY RUN] Would grant {folder_permission_level} on {workspace_folder} to SP {sp_id}", profile)
                    result.folder_permission = True
            else:
                if verbose:
                    print_warning("Skipping folder permission: missing workspace_folder or sp_id", profile)
        
        # Determine final status
        if result.workspace_access is False or result.cluster_creation is False or result.folder_permission is False:
            if result.workspace_access or result.cluster_creation or result.folder_permission:
                result.status = ConfigStatus.PARTIAL
            else:
                result.status = ConfigStatus.FAILED
        
    except Exception as e:
        result.status = ConfigStatus.FAILED
        result.error_message = str(e)
        if verbose:
            print_error(f"Exception: {e}", profile)
    
    result.duration_seconds = time.time() - start_time
    
    if verbose:
        status_msg = {
            ConfigStatus.SUCCESS: "[OK]",
            ConfigStatus.PARTIAL: "[WARN]",
            ConfigStatus.FAILED: "[ERROR]"
        }.get(result.status, "[?]")
        print(f"  {profile} {status_msg} Configuration complete: {result.status.value}")
    
    return result


def configure_all_profiles(
    profiles: List[str],
    sp_id: str,
    skip_workspace_access: bool = False,
    skip_cluster_creation: bool = False,
    skip_folder_permission: bool = False,
    workspace_folder: str = "/Workspace/Jio_Infosec_Remote_Jobs_DO_NOT_DELETE",
    folder_permission_level: str = "CAN_MANAGE",
    dry_run: bool = False,
    parallel: bool = False,
    max_workers: int = 5
) -> List[ProfileResult]:
    """Configure ACL for multiple profiles."""
    print_header(f"Configuring {len(profiles)} Profiles")
    print_info(f"Service Principal ID: {sp_id}")
    print_info(f"Parallel Execution: {parallel}")
    if parallel:
        print_info(f"Max Workers: {max_workers}")
    print()
    
    results: List[ProfileResult] = []
    
    if parallel:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_profile = {
                executor.submit(
                    configure_single_profile,
                    profile=profile,
                    sp_id=sp_id,
                    skip_workspace_access=skip_workspace_access,
                    skip_cluster_creation=skip_cluster_creation,
                    skip_folder_permission=skip_folder_permission,
                    workspace_folder=workspace_folder,
                    folder_permission_level=folder_permission_level,
                    dry_run=dry_run,
                    verbose=True
                ): profile for profile in profiles
            }
            
            for future in as_completed(future_to_profile):
                profile = future_to_profile[future]
                try:
                    result = future.result()
                    results.append(result)
                except Exception as e:
                    results.append(ProfileResult(
                        profile=profile,
                        status=ConfigStatus.FAILED,
                        error_message=str(e)
                    ))
    else:
        for profile in profiles:
            result = configure_single_profile(
                profile=profile,
                sp_id=sp_id,
                skip_workspace_access=skip_workspace_access,
                skip_cluster_creation=skip_cluster_creation,
                skip_folder_permission=skip_folder_permission,
                workspace_folder=workspace_folder,
                folder_permission_level=folder_permission_level,
                dry_run=dry_run,
                verbose=True
            )
            results.append(result)
    
    return results


def print_summary(results: List[ProfileResult]):
    """Print a summary of all profile configurations."""
    print_header("Configuration Summary")
    
    success_count = sum(1 for r in results if r.status == ConfigStatus.SUCCESS)
    partial_count = sum(1 for r in results if r.status == ConfigStatus.PARTIAL)
    failed_count = sum(1 for r in results if r.status == ConfigStatus.FAILED)
    skipped_count = sum(1 for r in results if r.status == ConfigStatus.SKIPPED)
    total_duration = sum(r.duration_seconds for r in results)
    
    print(f"\n  Total Profiles: {len(results)}")
    print(f"  Successful:     {success_count}")
    print(f"  Partial:        {partial_count}")
    print(f"  Failed:         {failed_count}")
    print(f"  Skipped:        {skipped_count}")
    print(f"  Total Duration: {total_duration:.2f}s")
    
    print("\n  " + "-" * 95)
    print(f"  {'Profile':<35} {'Status':<10} {'Access':<10} {'Cluster':<10} {'Folder':<10} {'Duration':<10}")
    print("  " + "-" * 95)
    
    for result in sorted(results, key=lambda r: r.profile):
        duration = f"{result.duration_seconds:.1f}s"
        access = "OK" if result.workspace_access else ("SKIP" if result.workspace_access is None else "FAIL")
        cluster = "OK" if result.cluster_creation else ("SKIP" if result.cluster_creation is None else "FAIL")
        folder = "OK" if result.folder_permission else ("SKIP" if result.folder_permission is None else "FAIL")
        
        status_indicator = {
            ConfigStatus.SUCCESS: "[OK]",
            ConfigStatus.PARTIAL: "[PART]",
            ConfigStatus.FAILED: "[FAIL]",
            ConfigStatus.SKIPPED: "[SKIP]"
        }.get(result.status, "[?]")
        
        print(f"  {result.profile:<35} {status_indicator:<10} {access:<10} {cluster:<10} {folder:<10} {duration:<10}")
    
    print("  " + "-" * 95)
    
    failed_results = [r for r in results if r.status == ConfigStatus.FAILED]
    if failed_results:
        print("\n  Failed Profiles:")
        for result in failed_results:
            print(f"    - {result.profile}: {result.error_message or 'Unknown error'}")
    
    # Save results to JSON
    results_file = get_project_root() / "acl_configuration_results.json"
    results_data = {
        "timestamp": datetime.now().isoformat(),
        "summary": {
            "total": len(results),
            "success": success_count,
            "partial": partial_count,
            "failed": failed_count,
            "skipped": skipped_count,
            "total_duration_seconds": total_duration
        },
        "results": [r.to_dict() for r in results]
    }
    
    with open(results_file, 'w') as f:
        json.dump(results_data, f, indent=2)
    
    print(f"\n  Results saved to: {results_file}")


# =============================================================================
# MAIN
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Configure Databricks Service Principal ACL permissions",
        epilog=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    # Profile selection
    profile_group = parser.add_mutually_exclusive_group()
    profile_group.add_argument(
        "--profile", "-p",
        help="Single Databricks CLI profile to use"
    )
    profile_group.add_argument(
        "--all-profiles",
        action="store_true",
        help="Run on ALL available profiles"
    )
    profile_group.add_argument(
        "--profiles",
        help="Comma-separated list of profiles to configure"
    )
    
    # Service principal
    parser.add_argument(
        "--service-principal-id", "--sp-id",
        dest="sp_id",
        help="Service principal application ID (required for multi-profile mode)"
    )
    
    # Skip options
    parser.add_argument(
        "--skip-workspace-access",
        action="store_true",
        help="Skip granting workspace access entitlement"
    )
    parser.add_argument(
        "--skip-cluster-creation",
        action="store_true",
        help="Skip granting unrestricted cluster creation permission"
    )
    parser.add_argument(
        "--skip-folder-permission",
        action="store_true",
        help="Skip granting workspace folder permission"
    )
    
    # Workspace folder options
    parser.add_argument(
        "--workspace-folder",
        default="/Workspace/Jio_Infosec_Remote_Jobs_DO_NOT_DELETE",
        help="Workspace folder path to grant permission on (default: /Workspace/Jio_Infosec_Remote_Jobs_DO_NOT_DELETE)"
    )
    parser.add_argument(
        "--folder-permission",
        choices=["CAN_READ", "CAN_RUN", "CAN_EDIT", "CAN_MANAGE"],
        default="CAN_MANAGE",
        help="Permission level for workspace folder (default: CAN_MANAGE)"
    )
    
    # Parallel execution options
    parser.add_argument(
        "--parallel",
        action="store_true",
        help="Run configurations in parallel (for multi-profile mode)"
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=5,
        help="Maximum parallel workers (default: 5)"
    )
    
    # Other options
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print commands without executing them"
    )
    parser.add_argument(
        "--list-profiles",
        action="store_true",
        help="List available Databricks profiles and exit"
    )
    
    args = parser.parse_args()
    
    # List profiles and exit
    if args.list_profiles:
        profiles = get_available_profiles()
        print("Available Databricks profiles:")
        for p in profiles:
            print(f"  - {p}")
        return 0
    
    # Determine profiles to configure
    profiles_to_configure = []
    
    if args.all_profiles:
        profiles_to_configure = get_available_profiles()
        print_info(f"Found {len(profiles_to_configure)} profiles to configure")
    elif args.profiles:
        profiles_to_configure = [p.strip() for p in args.profiles.split(',')]
    elif args.profile:
        profiles_to_configure = [args.profile]
    
    # Multi-profile mode
    if len(profiles_to_configure) > 1 or args.all_profiles:
        if not args.sp_id:
            print_error("--service-principal-id is required for multi-profile mode")
            sys.exit(1)
        
        print_header("Multi-Profile ACL Configuration")
        print_info(f"Profiles: {len(profiles_to_configure)}")
        print_info(f"Service Principal: {args.sp_id}")
        print_info(f"Dry Run: {args.dry_run}")
        
        results = configure_all_profiles(
            profiles=profiles_to_configure,
            sp_id=args.sp_id,
            skip_workspace_access=args.skip_workspace_access,
            skip_cluster_creation=args.skip_cluster_creation,
            skip_folder_permission=args.skip_folder_permission,
            workspace_folder=args.workspace_folder,
            folder_permission_level=args.folder_permission,
            dry_run=args.dry_run,
            parallel=args.parallel,
            max_workers=args.max_workers
        )
        
        print_summary(results)
        
        failed_count = sum(1 for r in results if r.status == ConfigStatus.FAILED)
        return 1 if failed_count > 0 else 0
    
    # Single profile mode
    print_header("Databricks Service Principal ACL Configuration")
    
    profile = args.profile if profiles_to_configure else None
    if not profile:
        profiles = get_available_profiles()
        print("\nAvailable profiles:")
        for i, p in enumerate(profiles, 1):
            print(f"  {i}. {p}")
        profile = interactive_prompt("\nEnter profile name or number", profiles[0] if profiles else None)
        if profile.isdigit():
            idx = int(profile) - 1
            if 0 <= idx < len(profiles):
                profile = profiles[idx]
    
    print_info(f"Using profile: {profile}")
    
    sp_id = args.sp_id
    if not sp_id and not (args.skip_workspace_access and args.skip_cluster_creation and args.skip_folder_permission):
        sp_id = interactive_prompt("\nEnter service principal application ID")
    
    all_success = True
    
    # Step 1: Grant Workspace Access
    if not args.skip_workspace_access:
        if sp_id:
            if not args.dry_run:
                success = grant_workspace_access(
                    service_principal_id=sp_id,
                    profile=profile
                )
                all_success = all_success and success
            else:
                print_header("Step 1: Grant Workspace Access (DRY RUN)")
                print_info(f"Would grant workspace access to SP {sp_id}")
        else:
            print_warning("Skipping workspace access: missing sp_id")
    else:
        print_info("Skipping workspace access (--skip-workspace-access)")
    
    # Step 2: Grant Unrestricted Cluster Creation
    if not args.skip_cluster_creation:
        if sp_id:
            if not args.dry_run:
                success = grant_unrestricted_cluster_creation(
                    service_principal_id=sp_id,
                    profile=profile
                )
                all_success = all_success and success
            else:
                print_header("Step 2: Grant Unrestricted Cluster Creation (DRY RUN)")
                print_info(f"Would grant unrestricted cluster creation to SP {sp_id}")
        else:
            print_warning("Skipping cluster creation: missing sp_id")
    else:
        print_info("Skipping cluster creation (--skip-cluster-creation)")
    
    # Step 3: Grant Workspace Folder Permission
    if not args.skip_folder_permission:
        if sp_id:
            if not args.dry_run:
                success = grant_workspace_folder_permission(
                    folder_path=args.workspace_folder,
                    service_principal_id=sp_id,
                    permission_level=args.folder_permission,
                    profile=profile
                )
                all_success = all_success and success
            else:
                print_header("Step 3: Grant Workspace Folder Permission (DRY RUN)")
                print_info(f"Would grant {args.folder_permission} on {args.workspace_folder} to SP {sp_id}")
        else:
            print_warning("Skipping folder permission: missing sp_id")
    else:
        print_info("Skipping folder permission (--skip-folder-permission)")
    
    # Summary
    print_header("Summary")
    
    if all_success:
        print_success("All steps completed successfully!")
        return 0
    else:
        print_error("Some steps failed. Please review the output above.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
