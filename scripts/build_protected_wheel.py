#!/usr/bin/env python3
"""
Build wheel for jio_infosec_lib.

This script:
1. Cleans previous build artifacts
2. Builds a pure Python wheel package
3. Outputs the wheel to the dist/ directory

Usage (from project root):
    python scripts/build_protected_wheel.py
    python scripts/build_protected_wheel.py --clean

Requirements:
    pip install setuptools wheel build
"""

import argparse
import subprocess
import shutil
import sys
import zipfile
from pathlib import Path


# Get project root (parent of scripts directory)
SCRIPT_DIR = Path(__file__).parent.resolve()
PROJECT_ROOT = SCRIPT_DIR.parent

# Configuration - paths relative to project root
PACKAGE_NAME = "jio_infosec_lib"
VERSION = "1.0.0"
SRC_DIR = PROJECT_ROOT / "src"
DIST_DIR = PROJECT_ROOT / "dist"


def clean_build_artifacts():
    """Remove all build artifacts."""
    dirs_to_clean = [
        DIST_DIR,
        PROJECT_ROOT / "build",
        PROJECT_ROOT / "build_protected",
        PROJECT_ROOT / "src" / "jio_infosec_lib.egg-info",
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


def show_python_version():
    """Display Python version being used."""
    version = sys.version_info
    print(f"Python version: {version.major}.{version.minor}.{version.micro}")


def build_wheel():
    """Build the pure Python wheel package."""
    print("\n" + "=" * 60)
    print("Building Python wheel package")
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
        print(f"ERROR: Wheel build failed!")
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")
        return False
    
    # Find the built wheel
    wheels = list(DIST_DIR.glob("*.whl"))
    if wheels:
        print(f"\nWheel built successfully!")
        for whl in wheels:
            print(f"  {whl}")
            # Show wheel contents (cross-platform)
            print(f"\nWheel contents:")
            with zipfile.ZipFile(whl, 'r') as zf:
                for info in zf.infolist():
                    print(f"  {info.file_size:>8}  {info.filename}")
        return True
    else:
        print("ERROR: No wheel file found in dist/")
        return False


def main():
    parser = argparse.ArgumentParser(
        description="Build Python wheel for jio_infosec_lib"
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Clean all build artifacts and exit"
    )
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("  JIO INFOSEC LIBRARY - WHEEL BUILD")
    print("=" * 60)
    print(f"  Package: {PACKAGE_NAME}")
    print(f"  Version: {VERSION}")
    print("=" * 60)
    
    if args.clean:
        clean_build_artifacts()
        return 0
    
    # Show Python version
    show_python_version()
    
    # Clean previous builds
    clean_build_artifacts()
    
    # Build wheel
    if not build_wheel():
        return 1
    
    print("\n" + "=" * 60)
    print("BUILD COMPLETE")
    print("=" * 60)
    print(f"Wheel location: {DIST_DIR}/")
    
    return 0


if __name__ == "__main__":
    sys.exit(main())
