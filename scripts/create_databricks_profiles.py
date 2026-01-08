#!/usr/bin/env python3
"""
Create Databricks CLI profiles from a configuration file.

Usage:
    python create_databricks_profiles.py --config profiles_config.json
    python create_databricks_profiles.py --config profiles_config.json --dry-run
"""

import argparse
import json
import os
import configparser
from pathlib import Path
from typing import Dict, List, Optional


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
    
    args = parser.parse_args()
    
    # Determine config path
    config_path = Path(args.output) if args.output else get_databricks_config_path()
    
    print(f"Databricks config file: {config_path}")
    print(f"Profiles config: {args.config}")
    print(f"Dry run: {args.dry_run}")
    print()
    
    # Load existing config
    config = load_existing_config(config_path)
    print(f"Existing profiles: {len(config.sections())}")
    
    # Load profiles to create
    profiles_config = load_profiles_config(args.config)
    profiles = profiles_config.get("profiles", [])
    print(f"Profiles to create/update: {len(profiles)}")
    print()
    
    # Create/update profiles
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
    
    # Print next steps for OAuth profiles
    oauth_profiles = [p for p in profiles if p.get("auth_type") == "oauth"]
    if oauth_profiles:
        print("\nNEXT STEPS for OAuth profiles:")
        print("Run the following commands to authenticate:")
        for p in oauth_profiles:
            print(f"  databricks auth login --host {p['host']} --profile {p['name']}")


if __name__ == "__main__":
    main()
