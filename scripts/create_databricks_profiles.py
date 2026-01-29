#!/usr/bin/env python3
"""
Create Databricks CLI profiles from a configuration file.

Usage:
    python create_databricks_profiles.py --config profiles_config.json
    python create_databricks_profiles.py --config profiles_config.json --dry-run
    python create_databricks_profiles.py --config profiles_config.json --login
"""

import argparse
import json
import os
import subprocess
import configparser
from pathlib import Path
from typing import Dict, List


def get_databricks_config_path() -> Path:
    """Get the path to the Databricks config file."""
    # Check environment variable first
    if os.environ.get("DATABRICKS_CONFIG_FILE"):
        return Path(os.environ["DATABRICKS_CONFIG_FILE"])
    
    # Default to ~/.databrickscfg
    return Path.home() / ".databrickscfg"


def load_existing_config(config_path: Path) -> configparser.ConfigParser:
    """Load existing Databricks config or create new one."""
    config = configparser.ConfigParser()
    if config_path.exists():
        config.read(config_path)
    return config


def load_profiles_config(config_file: str) -> Dict:
    """Load profiles configuration from JSON file."""
    with open(config_file, 'r') as f:
        return json.load(f)


def create_profile(config: configparser.ConfigParser, profile: Dict) -> str:
    """
    Create or update a profile in the config.
    
    Returns status message.
    """
    name = profile["name"]
    host = profile["host"]
    auth_type = profile.get("auth_type", "oauth")
    
    # Check if profile already exists
    action = "Updated" if config.has_section(name) else "Created"
    
    if not config.has_section(name):
        config.add_section(name)
    
    # Set host
    config.set(name, "host", host)
    
    # Set authentication based on type
    if auth_type == "service_principal":
        client_id = profile.get("client_id", "")
        client_secret = profile.get("client_secret", "")
        
        if client_id:
            config.set(name, "client_id", client_id)
        if client_secret:
            config.set(name, "client_secret", client_secret)
        
        # Remove token if switching from PAT to SP
        if config.has_option(name, "token"):
            config.remove_option(name, "token")
            
    elif auth_type == "pat":
        token = profile.get("token", "")
        if token:
            config.set(name, "token", token)
        
        # Remove SP credentials if switching from SP to PAT
        if config.has_option(name, "client_id"):
            config.remove_option(name, "client_id")
        if config.has_option(name, "client_secret"):
            config.remove_option(name, "client_secret")
            
    elif auth_type == "oauth":
        # For OAuth, just set host - user will run `databricks auth login`
        # Remove other auth methods
        for opt in ["token", "client_id", "client_secret"]:
            if config.has_option(name, opt):
                config.remove_option(name, opt)
    
    return f"{action} profile: {name} ({auth_type})"


def save_config(config: configparser.ConfigParser, config_path: Path) -> None:
    """Save the config file."""
    # Create backup
    if config_path.exists():
        backup_path = config_path.with_suffix(".databrickscfg.backup")
        import shutil
        shutil.copy(config_path, backup_path)
        print(f"Backup created: {backup_path}")
    
    with open(config_path, 'w') as f:
        config.write(f)


def print_profile_summary(config: configparser.ConfigParser) -> None:
    """Print summary of all profiles."""
    print("\n" + "=" * 60)
    print("DATABRICKS PROFILES SUMMARY")
    print("=" * 60)
    print(f"{'#':<4} {'Profile':<25} {'Host':<50}")
    print("-" * 60)
    
    for i, section in enumerate(config.sections(), 1):
        host = config.get(section, "host", fallback="N/A")
        # Truncate host if too long
        if len(host) > 47:
            host = host[:44] + "..."
        print(f"{i:<4} {section:<25} {host:<50}")
    
    print("=" * 60)


def run_oauth_login(profile: Dict, timeout: int = 60) -> str:
    """
    Run databricks auth login for an OAuth profile.
    
    Args:
        profile: Profile configuration dict
        timeout: Timeout in seconds (default: 60)
    
    Returns:
        "success", "failed", or "timeout"
    """
    name = profile["name"]
    host = profile["host"].strip()  # Remove any trailing whitespace
    
    print(f"\n  Initiating OAuth login for profile: {name}")
    print(f"  Host: {host}")
    print(f"  Timeout: {timeout}s")
    print("  " + "-" * 50)
    
    cmd = ["databricks", "auth", "login", "--host", host, "--profile", name]
    
    try:
        # Run with timeout - user must complete OAuth flow within timeout
        result = subprocess.run(cmd, timeout=timeout)
        
        if result.returncode == 0:
            print(f"  ✓ OAuth login successful for profile: {name}")
            return "success"
        else:
            print(f"  ✗ OAuth login failed for profile: {name} (exit code: {result.returncode})")
            return "failed"
    
    except subprocess.TimeoutExpired:
        print(f"  ⏱ OAuth login timed out for profile: {name} ({timeout}s)")
        print(f"    Skipping to next profile...")
        return "timeout"
            
    except FileNotFoundError:
        print("  ✗ Error: 'databricks' CLI not found. Please install it first.")
        return "failed"
    except Exception as e:
        print(f"  ✗ Error during OAuth login: {e}")
        return "failed"


def main():
    parser = argparse.ArgumentParser(
        description="Create Databricks CLI profiles from configuration file"
    )
    parser.add_argument(
        "--config", "-c",
        required=True,
        help="Path to profiles configuration JSON file"
    )
    parser.add_argument(
        "--dry-run", "-d",
        action="store_true",
        help="Preview changes without writing to config file"
    )
    parser.add_argument(
        "--output", "-o",
        help="Output path for databrickscfg (default: ~/.databrickscfg)"
    )
    parser.add_argument(
        "--login", "-l",
        action="store_true",
        help="Run OAuth login for OAuth profiles after creating them"
    )
    
    args = parser.parse_args()
    
    # Determine config path
    config_path = Path(args.output) if args.output else get_databricks_config_path()
    
    print(f"Databricks config file: {config_path}")
    print(f"Profiles config: {args.config}")
    print(f"Dry run: {args.dry_run}")
    print()
    
    # Load existing config
    config = load_existing_config(config_path)
    existing_count = len(config.sections())
    print(f"Existing profiles: {existing_count}")
    
    # Remove all existing profiles before creating new ones
    if existing_count > 0:
        print(f"Removing {existing_count} existing profile(s)...")
        for section in config.sections():
            config.remove_section(section)
        print("All existing profiles removed.")
    
    # Load profiles to create
    profiles_config = load_profiles_config(args.config)
    profiles = profiles_config.get("profiles", [])
    print(f"Profiles to create: {len(profiles)}")
    print()
    
    # Create profiles
    print("Processing profiles:")
    print("-" * 40)
    for profile in profiles:
        status = create_profile(config, profile)
        print(f"  ✓ {status}")
    print()
    
    # Save or preview
    if args.dry_run:
        print("DRY RUN - Changes not saved")
        print("\nPreview of config file:")
        print("-" * 40)
        import io
        output = io.StringIO()
        config.write(output)
        print(output.getvalue())
    else:
        save_config(config, config_path)
        print(f"Config saved to: {config_path}")
    
    # Print summary
    print_profile_summary(config)
    
    # Handle OAuth profiles
    oauth_profiles = [p for p in profiles if p.get("auth_type") == "oauth"]
    if oauth_profiles:
        if args.login and not args.dry_run:
            # Run OAuth login for each OAuth profile
            print("\n" + "=" * 60)
            print("OAUTH AUTHENTICATION")
            print("=" * 60)
            print(f"Running OAuth login for {len(oauth_profiles)} profile(s)...")
            
            success_count = 0
            failed_profiles = []
            timed_out_profiles = []
            
            for p in oauth_profiles:
                result = run_oauth_login(p, timeout=60)
                if result == "success":
                    success_count += 1
                elif result == "timeout":
                    timed_out_profiles.append(p["name"])
                else:
                    failed_profiles.append(p["name"])
            
            print("\n" + "-" * 60)
            print(f"OAuth login summary: {success_count}/{len(oauth_profiles)} successful")
            
            if timed_out_profiles:
                print(f"\nTimed out profiles: {', '.join(timed_out_profiles)}")
            
            if failed_profiles:
                print(f"Failed profiles: {', '.join(failed_profiles)}")
            
            # Show retry commands for failed/timed out profiles
            retry_profiles = failed_profiles + timed_out_profiles
            if retry_profiles:
                print("\nYou can retry manually with:")
                for p in oauth_profiles:
                    if p["name"] in retry_profiles:
                        print(f"  databricks auth login --host {p['host'].strip()} --profile {p['name']}")
        else:
            # Print next steps for OAuth profiles
            print("\nNEXT STEPS for OAuth profiles:")
            print("Run the following commands to authenticate (or re-run with --login flag):")
            for p in oauth_profiles:
                print(f"  databricks auth login --host {p['host'].strip()} --profile {p['name']}")


if __name__ == "__main__":
    main()
