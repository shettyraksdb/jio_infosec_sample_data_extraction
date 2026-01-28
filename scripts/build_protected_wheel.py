#!/usr/bin/env python3
"""
Build PyArmor-protected wheel for jio_infosec_lib.

This script:
1. Obfuscates the Python source code using PyArmor
2. Builds a wheel package from the obfuscated code
3. Outputs the wheel to the dist/ directory

Usage (from project root):
    python scripts/build_protected_wheel.py
    python scripts/build_protected_wheel.py --clean
    python scripts/build_protected_wheel.py --no-obfuscate  # Build without protection (for testing)

Requirements:
    pip install pyarmor setuptools wheel build
    
IMPORTANT: Build with Python 3.12 to match Databricks runtime:
    source .venv312/bin/activate
    python scripts/build_protected_wheel.py
"""

import argparse
import subprocess
import shutil
import sys
from pathlib import Path


# Get project root (parent of scripts directory)
SCRIPT_DIR = Path(__file__).parent.resolve()
PROJECT_ROOT = SCRIPT_DIR.parent

# Configuration - paths relative to project root
PACKAGE_NAME = "jio_infosec_lib"
VERSION = "1.0.0"
SRC_DIR = PROJECT_ROOT / "src"
BUILD_DIR = PROJECT_ROOT / "build_protected"
DIST_DIR = PROJECT_ROOT / "dist"


def clean_build_artifacts():
    """Remove all build artifacts."""
    dirs_to_clean = [
        BUILD_DIR,
        DIST_DIR,
        PROJECT_ROOT / "build",
        PROJECT_ROOT / "src" / "jio_infosec_lib.egg-info",
        PROJECT_ROOT / ".pyarmor",
    ]
    
    for d in dirs_to_clean:
        if d.exists():
            print(f"Removing {d}...")
            shutil.rmtree(d)
    
    # Clean __pycache__ directories
    for pycache in PROJECT_ROOT.rglob("__pycache__"):
        if ".venv" not in str(pycache):
            print(f"Removing {pycache}...")
            shutil.rmtree(pycache)
    
    print("Clean complete.")


def check_pyarmor_installed():
    """Check if PyArmor is installed."""
    try:
        result = subprocess.run(
            ["pyarmor", "--version"],
            capture_output=True,
            text=True
        )
        if result.returncode == 0:
            print(f"PyArmor version: {result.stdout.strip()}")
            return True
    except FileNotFoundError:
        pass
    
    print("ERROR: PyArmor is not installed.")
    print("Install it with: pip install pyarmor")
    return False


def check_python_version():
    """Check Python version for Databricks compatibility."""
    version = sys.version_info
    print(f"Python version: {version.major}.{version.minor}.{version.micro}")
    
    if version.major != 3 or version.minor != 12:
        print(f"\nWARNING: You are using Python {version.major}.{version.minor}")
        print("Databricks uses Python 3.12. The wheel may not work!")
        print("Use: source .venv312/bin/activate")
        return False
    return True


def obfuscate_source():
    """Obfuscate the source code using PyArmor."""
    print("\n" + "=" * 60)
    print("STEP 1: Obfuscating source code with PyArmor")
    print("=" * 60)
    
    # Clean previous build
    if BUILD_DIR.exists():
        shutil.rmtree(BUILD_DIR)
    BUILD_DIR.mkdir(parents=True)
    
    # Create src directory structure in build
    build_src = BUILD_DIR / "src"
    build_src.mkdir()
    
    # PyArmor obfuscation command
    # Target Linux platform for Databricks compatibility
    cmd = [
        "pyarmor", "gen",
        "--platform", "linux.x86_64",
        "--output", str(build_src),
        str(SRC_DIR / PACKAGE_NAME)
    ]
    
    print(f"Running: {' '.join(cmd)}")
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        print(f"ERROR: PyArmor obfuscation failed!")
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")
        return False
    
    print("Obfuscation complete.")
    print(f"Output: {build_src}")
    return True


def copy_build_files():
    """Copy necessary files for wheel build."""
    print("\n" + "=" * 60)
    print("STEP 2: Copying build configuration files")
    print("=" * 60)
    
    # Copy pyproject.toml
    shutil.copy(PROJECT_ROOT / "pyproject.toml", BUILD_DIR)
    print(f"Copied pyproject.toml to {BUILD_DIR}")
    
    # Copy README if exists
    readme_path = PROJECT_ROOT / "README.md"
    if readme_path.exists():
        shutil.copy(readme_path, BUILD_DIR)
        print(f"Copied README.md to {BUILD_DIR}")
    
    return True


def build_wheel():
    """Build the wheel package."""
    print("\n" + "=" * 60)
    print("STEP 3: Building wheel package")
    print("=" * 60)
    
    DIST_DIR.mkdir(exist_ok=True)
    
    # Use pip wheel to build
    cmd = [
        sys.executable, "-m", "build",
        "--wheel",
        "--outdir", str(DIST_DIR),
        str(BUILD_DIR)
    ]
    
    print(f"Running: {' '.join(cmd)}")
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        print(f"ERROR: Wheel build failed!")
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")
        
        # Try alternative method with pip wheel
        print("\nTrying alternative build method...")
        cmd_alt = [
            sys.executable, "-m", "pip", "wheel",
            "--no-deps",
            "--wheel-dir", str(DIST_DIR),
            str(BUILD_DIR)
        ]
        
        result = subprocess.run(cmd_alt, capture_output=True, text=True)
        
        if result.returncode != 0:
            print(f"ERROR: Alternative build also failed!")
            print(f"STDOUT: {result.stdout}")
            print(f"STDERR: {result.stderr}")
            return False
    
    # Find the built wheel
    wheels = list(DIST_DIR.glob("*.whl"))
    if wheels:
        print(f"\nWheel built successfully!")
        for whl in wheels:
            print(f"  {whl}")
        return True
    else:
        print("ERROR: No wheel file found in dist/")
        return False


def build_unprotected_wheel():
    """Build wheel without obfuscation (for testing)."""
    print("\n" + "=" * 60)
    print("Building UNPROTECTED wheel (for testing only)")
    print("=" * 60)
    
    DIST_DIR.mkdir(exist_ok=True)
    
    cmd = [
        sys.executable, "-m", "build",
        "--wheel",
        "--outdir", str(DIST_DIR),
        str(PROJECT_ROOT)
    ]
    
    print(f"Running: {' '.join(cmd)}")
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")
        
        # Try pip wheel
        cmd_alt = [
            sys.executable, "-m", "pip", "wheel",
            "--no-deps",
            "--wheel-dir", str(DIST_DIR),
            str(PROJECT_ROOT)
        ]
        result = subprocess.run(cmd_alt, capture_output=True, text=True)
        
        if result.returncode != 0:
            print(f"ERROR: Build failed!")
            return False
    
    wheels = list(DIST_DIR.glob("*.whl"))
    if wheels:
        print(f"\nWheel built successfully!")
        for whl in wheels:
            print(f"  {whl}")
        return True
    
    return False


def main():
    parser = argparse.ArgumentParser(
        description="Build PyArmor-protected wheel for jio_infosec_lib"
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Clean all build artifacts and exit"
    )
    parser.add_argument(
        "--no-obfuscate",
        action="store_true",
        help="Build without PyArmor obfuscation (for testing)"
    )
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("  JIO INFOSEC LIBRARY - PROTECTED WHEEL BUILD")
    print("=" * 60)
    print(f"  Package: {PACKAGE_NAME}")
    print(f"  Version: {VERSION}")
    print("=" * 60)
    
    if args.clean:
        clean_build_artifacts()
        return 0
    
    # Check Python version
    check_python_version()
    
    if args.no_obfuscate:
        if build_unprotected_wheel():
            print("\n" + "=" * 60)
            print("BUILD COMPLETE (UNPROTECTED)")
            print("=" * 60)
            print(f"Wheel location: {DIST_DIR}/")
            print("\nWARNING: This wheel is NOT protected!")
            return 0
        return 1
    
    # Check PyArmor
    if not check_pyarmor_installed():
        return 1
    
    # Run build steps
    if not obfuscate_source():
        return 1
    
    if not copy_build_files():
        return 1
    
    if not build_wheel():
        return 1
    
    print("\n" + "=" * 60)
    print("BUILD COMPLETE")
    print("=" * 60)
    print(f"Protected wheel location: {DIST_DIR}/")
    
    return 0


if __name__ == "__main__":
    sys.exit(main())
