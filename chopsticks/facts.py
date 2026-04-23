import re
import sys
from .helpers import output_lines


def routes():
    """Get the routing table."""
    pass


def ip():
    """Get the IP of the current host."""
    pass


def python_version(short=False):
    """Get the Python version."""
    if short:
        return list(sys.version_info[:2])
    return list(sys.version_info)


def python_executable():
    """Get the path to the Python interpreter."""
    pass
