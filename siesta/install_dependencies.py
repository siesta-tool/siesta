#!/usr/bin/env python3

"""Install the Python dependencies listed in the requirements.txt files of the project.

The files considered are the one at the repository root, if present, and those found
recursively under ``siesta/``. Each is installed with pip into the current interpreter.
"""

import os
import subprocess
import sys

def install_dependencies():
    """Install every requirements file at the repository root and under ``siesta/`` with pip.

    Raises:
        subprocess.CalledProcessError: If an installation fails.
    """
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    
    requirements_files = []

    # Requirements file at the repository root.
    root_req = os.path.join(project_root, "requirements.txt")
    if os.path.exists(root_req) and root_req not in requirements_files:
        requirements_files.append(root_req)

    # Requirements files under the siesta/ directory.
    target_dirs = ["siesta"]
    for d in target_dirs:
        target_path = os.path.join(project_root, d)
        if os.path.exists(target_path):
            for root_dir, dirs, files in os.walk(target_path):
                # Prune hidden directories, virtual environments and bytecode caches from the walk.
                dirs[:] = [d_name for d_name in dirs if not d_name.startswith('.') and d_name not in ('venv', 'env', '__pycache__')]
                if "requirements.txt" in files:
                    req_path = os.path.join(root_dir, "requirements.txt")
                    if req_path not in requirements_files:
                        requirements_files.append(req_path)

    
    print(f"Found {len(requirements_files)} requirement files.")
    
    for req_file in requirements_files:
        print(f"Installing from {req_file}...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-r", req_file])

if __name__ == "__main__":
    install_dependencies()