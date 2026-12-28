#!/usr/bin/env python3
"""Command-line entry point of the Siesta framework.

Without a module name, the API server is started; with a module name, that module is run once
from the command line. The dependencies must be installed before the first run::

    python3 siesta/install_dependencies.py

Examples (from the repository root)::

    # Start the API server with the default configuration.
    python3 main.py

    # Start the API server with a given system configuration.
    python3 main.py --config config/siesta.config.json

    # Run a single module from the command line.
    python3 main.py --config config/siesta.config.json indexing --indexing_config config/index.config.json

    # Show or change the system configuration.
    python3 main.py system --schema
    python3 main.py system --set max_concurrent_tasks=4
"""

import sys;from pathlib import Path;sys.path.insert(0, str(Path(__file__).parent.parent))
from siesta.core.app import Siesta
from siesta.api import router
import argparse
import logging
logging.getLogger('py4j.java_gateway').setLevel(logging.ERROR)
logging.getLogger('py4j').setLevel(logging.ERROR)
logging.getLogger('SLF4J').setLevel(logging.FATAL)
logging.getLogger('Spark').setLevel(logging.ERROR)
logging.getLogger('log4j').setLevel(logging.ERROR)


def main(args):
    """Run a module if a module name is given (before or after ``--config``), or start the API server otherwise.

    Args:
        args: The command-line arguments, excluding the program name.
    """
    parser = argparse.ArgumentParser(description="Siesta Framework - API Mode")
    parser.add_argument('--config', type=str, help='Path to system configuration JSON file (otherwise, using default)', required=False)
    parsed_args, rest = parser.parse_known_args(args)

    if rest and not rest[0].startswith('-'):
        Siesta.with_args(args)
        return
    parser.parse_args(args)  # Rejects any argument other than --config in API mode.

    app = Siesta(config_path=parsed_args.config)
    app.startup()
    router.startup(app)

if __name__ == "__main__":
    main(sys.argv[1:])