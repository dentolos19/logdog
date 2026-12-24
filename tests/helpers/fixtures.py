"""Shared setup for the Python tests: in-memory D1 stand-ins and the server on `sys.path`."""

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

os.environ["LOGDOG_DATA_URL"] = "sqlite:"
os.environ["SECRET_KEY"] = "test-secret-with-at-least-thirty-two-characters"
os.environ["OPENROUTER_API_KEY"] = "test"
sys.path.insert(0, str(ROOT / "src" / "backend"))

from lib import storage
from lib.database import disconnect


def reset():
    """Start each test with empty databases and no stored objects."""
    disconnect()
    storage._memory.clear()
