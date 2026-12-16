"""
job_control.py -- small helpers several jobs share: is the streaming job
running, which SQL files define the schema, which landed files count.
"""

import fnmatch
import glob
import os
import subprocess

import settings


def streaming_job_running() -> bool:
    """True when stream_events.py runs in this container (pgrep exits 0)."""
    finished = subprocess.run(["pgrep", "-f", "stream_events.py"], capture_output=True, text=True)
    return finished.returncode == 0


def schema_files() -> list:
    """The schema's SQL files, in the order they must run (001, 002, ...)."""
    return sorted(glob.glob(os.path.join(settings.SQL_DIR, "*.sql")))


def is_landed_file(file_name: str) -> bool:
    """A finished feed file. The storefront's half-written ".<name>.partial"
    files never match, because their names start with a dot."""
    return fnmatch.fnmatch(file_name, settings.LANDING_FILE_GLOB)


def landed_file_paths(landing_dir: str) -> list:
    """Every finished feed file in the folder, in name order."""
    return sorted(glob.glob(os.path.join(landing_dir, settings.LANDING_FILE_GLOB)))
