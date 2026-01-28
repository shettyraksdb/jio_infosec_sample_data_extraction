#!/usr/bin/env python3
"""
Build Cython-compiled wheel for jio_infosec_lib.

This script:
1. Compiles Python source code to C using Cython
2. Compiles C to native .so extensions
3. Builds a wheel package with the compiled extensions

Usage (from project root):
    python scripts/build_protected_wheel.py
    python scripts/build_protected_wheel.py --clean
    python scripts/build_protected_wheel.py --no-compile  # Build without Cython (for testing)
    python scripts/build_protected_wheel.py --docker      # Build for Linux using Docker

Requirements:
    pip install cython setuptools wheel build

IMPORTANT: 
    - For local testing on macOS: builds for macOS
    - For Databricks (Linux): use --docker flag or build on a Linux machine

    source .venv312/bin/activate
    python scripts/build_protected_wheel.py --docker
"""

import argparse
import subprocess
import shutil
import sys
import os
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
    
    # Clean .c and .so files from src
    for ext in ["*.c", "*.so", "*.pyd"]:
        for f in (SRC_DIR / PACKAGE_NAME).rglob(ext):
            print(f"Removing {f}...")
            f.unlink()
    
    print("Clean complete.")


def check_cython_installed():
    """Check if Cython is installed."""
    try:
        result = subprocess.run(
            [sys.executable, "-c", "import Cython; print(Cython.__version__)"],
            capture_output=True,
            text=True
        )
        if result.returncode == 0:
            print(f"Cython version: {result.stdout.strip()}")
            return True
    except Exception:
        pass
    
    print("ERROR: Cython is not installed.")
    print("Install it with: pip install cython")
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


def create_setup_py():
    """Create a setup.py file for Cython compilation."""
    setup_content = '''#!/usr/bin/env python3
"""Setup script for Cython compilation."""
from setuptools import setup, find_packages
from Cython.Build import cythonize
from Cython.Distutils import build_ext
import os

def main():
    # Get the package directory
    package_dir = os.path.join(os.path.dirname(__file__), "src", "jio_infosec_lib")
    
    # Find all .py files to compile (except __init__.py)
    py_files = []
    for root, dirs, files in os.walk(package_dir):
        for f in files:
            if f.endswith(".py") and f != "__init__.py":
                py_files.append(os.path.join(root, f))
    
    # Cython compiler directives for better obfuscation
    compiler_directives = {
        "language_level": "3",
        "embedsignature": False,  # Don't embed signatures
        "annotation_typing": False,
    }
    
    setup(
        name="jio_infosec_lib",
        version="1.0.0",
        packages=find_packages(where="src"),
        package_dir={"": "src"},
        ext_modules=cythonize(
            py_files,
            compiler_directives=compiler_directives,
            nthreads=0,  # Disable parallel to avoid multiprocessing issues
        ),
        cmdclass={"build_ext": build_ext},
        zip_safe=False,
    )

if __name__ == "__main__":
    main()
'''
    
    setup_path = BUILD_DIR / "setup.py"
    setup_path.write_text(setup_content)
    print(f"Created {setup_path}")
    return True


def compile_with_cython():
    """Compile source code using Cython."""
    print("\n" + "=" * 60)
    print("STEP 1: Compiling source code with Cython")
    print("=" * 60)
    
    # Clean previous build
    if BUILD_DIR.exists():
        shutil.rmtree(BUILD_DIR)
    BUILD_DIR.mkdir(parents=True)
    
    # Copy source to build directory
    build_src = BUILD_DIR / "src" / PACKAGE_NAME
    shutil.copytree(SRC_DIR / PACKAGE_NAME, build_src)
    print(f"Copied source to {build_src}")
    
    # Create setup.py for Cython
    create_setup_py()
    
    # Run Cython compilation
    print("\nCompiling with Cython...")
    cmd = [
        sys.executable, "setup.py", "build_ext", "--inplace"
    ]
    
    print(f"Running: {' '.join(cmd)}")
    
    result = subprocess.run(
        cmd, 
        capture_output=True, 
        text=True,
        cwd=str(BUILD_DIR)
    )
    
    if result.returncode != 0:
        print(f"ERROR: Cython compilation failed!")
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")
        return False
    
    print(result.stdout)
    
    # Remove .py source files (keep only .so and __init__.py)
    for py_file in build_src.glob("*.py"):
        if py_file.name != "__init__.py":
            print(f"Removing source: {py_file.name}")
            py_file.unlink()
    
    # Remove .c files (intermediate)
    for c_file in build_src.glob("*.c"):
        print(f"Removing intermediate: {c_file.name}")
        c_file.unlink()
    
    # List compiled files
    print("\nCompiled files:")
    for f in build_src.glob("*"):
        print(f"  {f.name}")
    
    return True


def copy_build_files():
    """Copy necessary files for wheel build."""
    print("\n" + "=" * 60)
    print("STEP 2: Copying build configuration files")
    print("=" * 60)
    
    # Create a simple pyproject.toml for wheel building (no Cython needed)
    pyproject_content = '''[build-system]
requires = ["setuptools>=61.0", "wheel"]
build-backend = "setuptools.build_meta"

[project]
name = "jio_infosec_lib"
version = "1.0.0"
description = "JIO InfoSec Library - Compiled"
requires-python = ">=3.10"

[tool.setuptools]
packages = ["jio_infosec_lib"]
package-dir = {"" = "src"}

[tool.setuptools.package-data]
jio_infosec_lib = ["*.so", "*.pyd"]
'''
    
    pyproject_path = BUILD_DIR / "pyproject.toml"
    pyproject_path.write_text(pyproject_content)
    print(f"Created {pyproject_path}")
    
    # Remove the setup.py to avoid Cython dependency during wheel build
    setup_py = BUILD_DIR / "setup.py"
    if setup_py.exists():
        setup_py.unlink()
        print("Removed setup.py (no longer needed)")
    
    return True


def build_wheel():
    """Build the wheel package."""
    print("\n" + "=" * 60)
    print("STEP 3: Building wheel package")
    print("=" * 60)
    
    DIST_DIR.mkdir(exist_ok=True)
    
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
        return False
    
    # Find the built wheel
    wheels = list(DIST_DIR.glob("*.whl"))
    if wheels:
        print(f"\nWheel built successfully!")
        for whl in wheels:
            print(f"  {whl}")
            # Show wheel contents
            subprocess.run(["unzip", "-l", str(whl)], capture_output=False)
        return True
    else:
        print("ERROR: No wheel file found in dist/")
        return False


def build_with_docker():
    """Build wheel for Linux using Docker (manylinux)."""
    print("\n" + "=" * 60)
    print("BUILDING FOR LINUX USING DOCKER")
    print("=" * 60)
    
    # Check if Docker is available
    result = subprocess.run(["docker", "--version"], capture_output=True, text=True)
    if result.returncode != 0:
        print("ERROR: Docker is not installed or not running.")
        print("Install Docker Desktop and try again.")
        return False
    
    print(f"Docker: {result.stdout.strip()}")
    
    # Clean previous builds
    if DIST_DIR.exists():
        shutil.rmtree(DIST_DIR)
    DIST_DIR.mkdir()
    
    # Create a Dockerfile for building
    dockerfile_content = '''FROM python:3.12-slim

RUN apt-get update && apt-get install -y gcc g++ && rm -rf /var/lib/apt/lists/*
RUN pip install cython setuptools wheel build

WORKDIR /app
COPY src/ /app/src/
COPY pyproject.toml /app/

# Create setup.py for Cython
RUN cat > /app/setup.py << 'SETUP_EOF'
from setuptools import setup, find_packages
from Cython.Build import cythonize
import os

package_dir = "/app/src/jio_infosec_lib"
py_files = [os.path.join(package_dir, f) for f in os.listdir(package_dir) 
            if f.endswith(".py") and f != "__init__.py"]

setup(
    name="jio_infosec_lib",
    version="1.0.0",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    ext_modules=cythonize(py_files, compiler_directives={"language_level": "3"}, nthreads=4),
    zip_safe=False,
)
SETUP_EOF

# Build
RUN python setup.py build_ext --inplace

# Remove source .py files (keep __init__.py)
RUN find /app/src -name "*.py" ! -name "__init__.py" -delete
RUN find /app/src -name "*.c" -delete

# Build wheel
RUN python -m build --wheel --outdir /app/dist
'''
    
    dockerfile_path = PROJECT_ROOT / "Dockerfile.build"
    dockerfile_path.write_text(dockerfile_content)
    print(f"Created {dockerfile_path}")
    
    # Build Docker image
    print("\nBuilding Docker image...")
    cmd = [
        "docker", "build",
        "-f", str(dockerfile_path),
        "-t", "jio-infosec-builder",
        str(PROJECT_ROOT)
    ]
    
    result = subprocess.run(cmd, capture_output=False)
    if result.returncode != 0:
        print("ERROR: Docker build failed!")
        return False
    
    # Extract wheel from container
    print("\nExtracting wheel from container...")
    
    # Create container and copy wheel out
    container_name = "jio-build-temp"
    subprocess.run(["docker", "rm", "-f", container_name], capture_output=True)
    
    subprocess.run([
        "docker", "create", "--name", container_name, "jio-infosec-builder"
    ], capture_output=True)
    
    subprocess.run([
        "docker", "cp", f"{container_name}:/app/dist/.", str(DIST_DIR)
    ], capture_output=True)
    
    subprocess.run(["docker", "rm", "-f", container_name], capture_output=True)
    
    # Cleanup
    dockerfile_path.unlink()
    
    # Show results
    wheels = list(DIST_DIR.glob("*.whl"))
    if wheels:
        print(f"\nLinux wheel built successfully!")
        for whl in wheels:
            print(f"  {whl}")
        return True
    else:
        print("ERROR: No wheel file found!")
        return False


def build_unprotected_wheel():
    """Build wheel without Cython compilation (for testing)."""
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
        description="Build Cython-compiled wheel for jio_infosec_lib"
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Clean all build artifacts and exit"
    )
    parser.add_argument(
        "--no-compile",
        action="store_true",
        help="Build without Cython compilation (for testing)"
    )
    parser.add_argument(
        "--docker",
        action="store_true",
        help="Build for Linux using Docker (required for Databricks)"
    )
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("  JIO INFOSEC LIBRARY - CYTHON COMPILED WHEEL BUILD")
    print("=" * 60)
    print(f"  Package: {PACKAGE_NAME}")
    print(f"  Version: {VERSION}")
    print("=" * 60)
    
    if args.clean:
        clean_build_artifacts()
        return 0
    
    # Check Python version
    check_python_version()
    
    if args.no_compile:
        if build_unprotected_wheel():
            print("\n" + "=" * 60)
            print("BUILD COMPLETE (UNPROTECTED)")
            print("=" * 60)
            print(f"Wheel location: {DIST_DIR}/")
            print("\nWARNING: This wheel is NOT compiled - source code is visible!")
            return 0
        return 1
    
    if args.docker:
        if build_with_docker():
            print("\n" + "=" * 60)
            print("BUILD COMPLETE (LINUX)")
            print("=" * 60)
            print(f"Wheel location: {DIST_DIR}/")
            print("\nThis wheel is compiled for Linux and ready for Databricks.")
            return 0
        return 1
    
    # Check Cython
    if not check_cython_installed():
        return 1
    
    # Run build steps
    if not compile_with_cython():
        return 1
    
    if not copy_build_files():
        return 1
    
    if not build_wheel():
        return 1
    
    print("\n" + "=" * 60)
    print("BUILD COMPLETE")
    print("=" * 60)
    print(f"Compiled wheel location: {DIST_DIR}/")
    print("\nNOTE: This wheel is built for the current platform.")
    print("For Databricks (Linux), use: python scripts/build_protected_wheel.py --docker")
    
    return 0


if __name__ == "__main__":
    sys.exit(main())
