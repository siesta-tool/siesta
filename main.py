#!/usr/bin/env python3

"""Entry point of the Siesta framework; delegates to ``siesta.siesta.main`` (see that module for usage)."""
import sys
from siesta import siesta

siesta.main(sys.argv[1:])