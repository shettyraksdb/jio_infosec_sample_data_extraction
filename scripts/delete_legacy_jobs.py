#!/usr/bin/env python3
"""
Delete the 3 legacy jobs that were consolidated into the workflow.

Jobs removed from DAB (now in jio_infosec_dbx_table_volume_sample_extracts_workflow):
  1. jio_infosec_dbx_table_sample_extracts
  2. jio_infosec_dbx_volume_sample_extracts
  3. jio_infosec_dbx_pii_config_table_extracts

Usage:
    python delete_legacy_jobs.py
    python delete_legacy_jobs.py --dry-run
    python delete_legacy_jobs.py --profiles adb-prod,adb-staging
    python delete_legacy_jobs.py --yes
"""

import argparse
import configparser
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Dict, List, Tuple

# Job names to delete (exact match)
LEGACY_JOBS = [
    "jio_infosec_dbx_table_sample_extracts",
    "jio_infosec_dbx_volume_sample_extracts",
    "jio_infosec_dbx_pii_config_table_extracts",
]


def get_databricks_config_path() -> Path:
    """Get path to Databricks config file."""
    if os.environ.get("DATABRICKS_CONFIG_FILE"):
        return Path(os.environ["DATABRICKS_CONFIG_FILE"])
    return Path.home() / ".databrickscfg"


def read_profiles(config_path: Path) -> Dict[str, str]:
    """Read profile -> host from ~/.databrickscfg."""
    if not config_path.exists():
        raise FileNotFoundError(f"Config not found: {config_path}")
    config = configparser.ConfigParser()
    config.read(config_path)
    profiles = {}
    for section in config.sections():
        host = config.get(section, "host", fallback=None)
        if host:
            profiles[section] = host.strip()
    return profiles


def list_jobs(profile: str, host: str) -> List[dict]:
    """List jobs in workspace. Returns list of job dicts."""
    env = os.environ.copy()
    env["DATABRICKS_CONFIG_PROFILE"] = profile
    env["DATABRICKS_HOST"] = host
    cmd = ["databricks", "jobs", "list", "--limit", "100", "--output", "json"]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=120)
        if result.returncode != 0:
            return []
        data = json.loads(result.stdout)
        return data if isinstance(data, list) else data.get("jobs", [])
    except (subprocess.TimeoutExpired, json.JSONDecodeError, Exception):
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
            timeout=60,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, Exception):
        return False


def find_legacy_jobs(jobs: List[dict]) -> List[Tuple[int, str]]:
    """Find jobs matching legacy names. Returns [(job_id, job_name), ...]."""
    found = []
    name_set = set(LEGACY_JOBS)
    for job in jobs:
        name = job.get("settings", {}).get("name", "") or job.get("name", "")
        job_id = job.get("job_id")
        if name in name_set and job_id:
            found.append((job_id, name))
    return found


def run_for_workspace(
    profile: str, host: str, dry_run: bool
) -> Tuple[int, int, List[str]]:
    """
    Find and delete legacy jobs in one workspace.
    Returns (deleted, failed, error_messages).
    """
    deleted, failed = 0, 0
    errors = []
    jobs = list_jobs(profile, host)
    if not jobs:
        return 0, 0, []

    to_delete = find_legacy_jobs(jobs)
    for job_id, job_name in to_delete:
        if dry_run:
            print(f"  [DRY RUN] Would delete: {job_name} (id={job_id})")
            deleted += 1
            continue
        if delete_job(job_id, profile, host):
            print(f"  ✓ Deleted: {job_name} (id={job_id})")
            deleted += 1
        else:
            print(f"  ✗ Failed: {job_name} (id={job_id})")
            failed += 1
            errors.append(f"{profile}: {job_name} id={job_id}")

    return deleted, failed, errors


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Delete legacy PII extraction jobs from Databricks workspaces"
    )
    parser.add_argument(
        "--config-file",
        default=None,
        help="Path to Databricks config (default: ~/.databrickscfg)",
    )
    parser.add_argument(
        "--profiles",
        help="Comma-separated profiles (default: all)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Show what would be deleted")
    parser.add_argument("--yes", "-y", action="store_true", help="Skip confirmation")
    args = parser.parse_args()

    config_path = Path(args.config_file) if args.config_file else get_databricks_config_path()
    try:
        all_profiles = read_profiles(config_path)
    except FileNotFoundError as e:
        print(f"Error: {e}")
        return 1

    if not all_profiles:
        print("Error: No profiles found")
        return 1

    profiles = all_profiles.copy()
    if args.profiles:
        include = [p.strip() for p in args.profiles.split(",")]
        profiles = {k: v for k, v in profiles.items() if k in include}
        missing = set(include) - set(profiles.keys())
        if missing:
            print(f"Warning: Profiles not found: {', '.join(missing)}")
    if not profiles:
        print("Error: No profiles selected")
        return 1

    print("=" * 60)
    print("  DELETE LEGACY PII EXTRACTION JOBS")
    print("=" * 60)
    print(f"  Jobs to delete: {', '.join(LEGACY_JOBS)}")
    print(f"  Workspaces: {len(profiles)}")
    print(f"  Mode: {'DRY RUN (no changes)' if args.dry_run else 'DELETE'}")
    print("=" * 60)

    if not args.dry_run and not args.yes:
        confirm = input("\nProceed? (yes/no): ").strip().lower()
        if confirm != "yes":
            print("Cancelled.")
            return 0

    total_deleted, total_failed = 0, 0
    all_errors = []

    for profile, host in profiles.items():
        print(f"\n{profile} ({host})")
        deleted, failed, errors = run_for_workspace(profile, host, args.dry_run)
        total_deleted += deleted
        total_failed += failed
        all_errors.extend(errors)

    print("\n" + "=" * 60)
    print(f"  Summary: {total_deleted} deleted, {total_failed} failed")
    print("=" * 60)
    if all_errors:
        print("\nFailed deletions:")
        for e in all_errors:
            print(f"  - {e}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
