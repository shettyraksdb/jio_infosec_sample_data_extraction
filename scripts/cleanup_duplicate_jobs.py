#!/usr/bin/env python3
"""
Cleanup duplicate Databricks jobs.

Finds jobs with the same name, keeps the most recently created one,
and deletes the older duplicates.

Usage:
    python cleanup_duplicate_jobs.py --profile adb-workspace-dev
    python cleanup_duplicate_jobs.py --profile adb-workspace-dev --dry-run
    python cleanup_duplicate_jobs.py --profile adb-workspace-dev --job-prefix jio_infosec
"""

import argparse
import json
import os
import subprocess
import sys
from collections import defaultdict
from datetime import datetime
from typing import List, Dict, Tuple, Optional


def run_databricks_command(command: list, profile: str, timeout: int = 120) -> tuple:
    """
    Run a Databricks CLI command.
    
    Returns:
        Tuple of (success, output, error)
    """
    env = os.environ.copy()
    env["DATABRICKS_CONFIG_PROFILE"] = profile
    
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout
        )
        return result.returncode == 0, result.stdout, result.stderr
    except subprocess.TimeoutExpired:
        return False, "", "Command timed out"
    except Exception as e:
        return False, "", str(e)


def list_jobs(profile: str) -> list:
    """List all jobs in the workspace."""
    success, stdout, stderr = run_databricks_command(
        ["databricks", "jobs", "list", "--output", "json"],
        profile,
        timeout=300  # 5 minutes for large workspaces
    )
    
    if not success:
        print(f"  Failed to list jobs: {stderr[:200] if stderr else 'Unknown error'}")
        return []
    
    try:
        # Handle both array response and object with "jobs" key
        data = json.loads(stdout)
        if isinstance(data, list):
            return data
        return data.get("jobs", []) if isinstance(data, dict) else []
    except json.JSONDecodeError:
        return []


def delete_job(job_id: int, profile: str) -> bool:
    """Delete a job by ID."""
    # Use positional argument (correct syntax for databricks CLI)
    success, stdout, stderr = run_databricks_command(
        ["databricks", "jobs", "delete", str(job_id)],
        profile,
        timeout=30
    )
    return success


def find_duplicates(jobs: list, job_prefix: str = None) -> dict:
    """
    Find duplicate jobs by name.
    
    Returns:
        Dict mapping job_name -> list of job_ids
    """
    name_to_jobs = defaultdict(list)
    
    for job in jobs:
        job_name = job.get("settings", {}).get("name", "")
        job_id = job.get("job_id")
        created_time = job.get("created_time", 0)
        
        # Filter by prefix if specified
        if job_prefix and not job_name.startswith(job_prefix):
            continue
        
        if job_name and job_id:
            name_to_jobs[job_name].append({
                "job_id": job_id,
                "created_time": created_time,
                "name": job_name
            })
    
    # Return only duplicates (more than 1 job with same name)
    return {name: jobs for name, jobs in name_to_jobs.items() if len(jobs) > 1}


def cleanup_duplicates_silent(profile: str, job_prefix: str = "jio_infosec") -> Tuple[int, int]:
    """
    Silently find and delete duplicate jobs, keeping the most recent one.
    Used by deploy script for automatic cleanup.
    
    Returns:
        Tuple of (deleted_count, failed_count)
    """
    # List all jobs
    jobs = list_jobs(profile)
    
    if not jobs:
        return 0, 0
    
    # Find duplicates
    duplicates = find_duplicates(jobs, job_prefix)
    
    if not duplicates:
        return 0, 0
    
    deleted = 0
    failed = 0
    
    for job_name, job_list in duplicates.items():
        # Sort by created_time descending (newest first)
        job_list.sort(key=lambda x: x["created_time"], reverse=True)
        
        # Delete all except the newest (first one)
        for job in job_list[1:]:
            if delete_job(job["job_id"], profile):
                deleted += 1
            else:
                failed += 1
    
    return deleted, failed


def cleanup_duplicates(profile: str, job_prefix: str = None, dry_run: bool = False, auto_confirm: bool = False):
    """
    Find and delete duplicate jobs, keeping the most recent one.
    Interactive mode with detailed output.
    """
    print(f"\n{'='*60}")
    print(f"  DUPLICATE JOB CLEANUP")
    print(f"{'='*60}")
    print(f"  Profile: {profile}")
    print(f"  Job prefix filter: {job_prefix or '(all jobs)'}")
    print(f"  Dry run: {dry_run}")
    print(f"{'='*60}\n")
    
    # List all jobs
    print("Fetching jobs...")
    jobs = list_jobs(profile)
    
    if not jobs:
        print("No jobs found or error fetching jobs.")
        return 0, 0
    
    print(f"Found {len(jobs)} total jobs\n")
    
    # Find duplicates
    duplicates = find_duplicates(jobs, job_prefix)
    
    if not duplicates:
        print("No duplicate jobs found.")
        return 0, 0
    
    print(f"Found {len(duplicates)} job name(s) with duplicates:\n")
    
    total_to_delete = 0
    jobs_to_delete = []
    
    for job_name, job_list in duplicates.items():
        # Sort by created_time descending (newest first)
        job_list.sort(key=lambda x: x["created_time"], reverse=True)
        
        print(f"  Job: {job_name}")
        print(f"  {'-'*50}")
        
        for i, job in enumerate(job_list):
            created = datetime.fromtimestamp(job["created_time"] / 1000).strftime("%Y-%m-%d %H:%M:%S") if job["created_time"] else "Unknown"
            
            if i == 0:
                print(f"    [KEEP]   ID: {job['job_id']}, Created: {created}")
            else:
                print(f"    [DELETE] ID: {job['job_id']}, Created: {created}")
                jobs_to_delete.append(job)
                total_to_delete += 1
        
        print()
    
    if not jobs_to_delete:
        print("No jobs to delete.")
        return 0, 0
    
    print(f"{'='*60}")
    print(f"  Summary: {total_to_delete} job(s) to delete")
    print(f"{'='*60}\n")
    
    if dry_run:
        print("[DRY RUN] No jobs were deleted.")
        return 0, 0
    
    # Confirm deletion (unless auto_confirm)
    if not auto_confirm:
        confirm = input(f"Delete {total_to_delete} duplicate job(s)? (yes/no): ").strip().lower()
        if confirm not in ['yes', 'y']:
            print("Cancelled.")
            return 0, 0
    
    # Delete duplicates
    print("\nDeleting duplicate jobs...")
    deleted = 0
    failed = 0
    
    for job in jobs_to_delete:
        print(f"  Deleting job {job['job_id']} ({job['name']})...", end=" ")
        if delete_job(job["job_id"], profile):
            print("✓")
            deleted += 1
        else:
            print("✗ Failed")
            failed += 1
    
    print(f"\nDone. Deleted: {deleted}, Failed: {failed}")
    return deleted, failed


def main():
    parser = argparse.ArgumentParser(
        description="Cleanup duplicate Databricks jobs"
    )
    parser.add_argument(
        "--profile", "-p",
        required=True,
        help="Databricks CLI profile name"
    )
    parser.add_argument(
        "--job-prefix", "-j",
        default="jio_infosec",
        help="Filter jobs by name prefix (default: jio_infosec)"
    )
    parser.add_argument(
        "--dry-run", "-d",
        action="store_true",
        help="Show what would be deleted without actually deleting"
    )
    parser.add_argument(
        "--yes", "-y",
        action="store_true",
        help="Skip confirmation prompt"
    )
    
    args = parser.parse_args()
    
    cleanup_duplicates(
        profile=args.profile,
        job_prefix=args.job_prefix,
        dry_run=args.dry_run,
        auto_confirm=args.yes
    )


if __name__ == "__main__":
    main()
