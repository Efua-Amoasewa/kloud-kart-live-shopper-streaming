"""
runlog.py -- a run log for every job: what ran, on what machine, each stage
with its time and counts, and any error with the stage it came from.

Each run writes evidence/run_logs/<run_id>-<job>.jsonl, one JSON object per
line, and prints a short line per entry unless quiet=True.
"""

import contextlib
import datetime as dt
import json
import os
import platform
import sys
import time


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def read_text_file(path: str) -> str:
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read().strip()
    except OSError:
        return "unavailable"


def cpu_model() -> str:
    for line in read_text_file("/proc/cpuinfo").splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return platform.processor() or "unknown"


def container_cpu_limit() -> str:
    """cgroup v2 'quota period' -> CPUs, e.g. '200000 100000' -> 2.0."""
    quota_and_period = read_text_file("/sys/fs/cgroup/cpu.max").split()
    if len(quota_and_period) == 2 and quota_and_period[0].isdigit():
        return str(int(quota_and_period[0]) / int(quota_and_period[1]))
    return "not limited"


def container_memory_limit_mib() -> str:
    limit = read_text_file("/sys/fs/cgroup/memory.max")
    bytes_per_mib = 1024 * 1024
    return str(int(limit) // bytes_per_mib) if limit.isdigit() else "not limited"


def environment() -> dict:
    """The machine every number in this run was measured on."""
    return {
        "os": platform.platform(),
        "cpu_model": cpu_model(),
        "cpus_visible": os.cpu_count(),
        "container_cpu_limit": container_cpu_limit(),
        "container_memory_limit_mib": container_memory_limit_mib(),
        "python": platform.python_version(),
    }


class RunLog:
    def __init__(self, job: str, log_dir: str, quiet: bool = False, extra: dict = None):
        self.job = job
        self.quiet = quiet
        self.run_id = utc_now().strftime("%Y%m%dT%H%M%SZ")
        os.makedirs(log_dir, exist_ok=True)
        self.path = os.path.join(log_dir, f"{self.run_id}-{job}.jsonl")
        self.write("run_started", command=" ".join(sys.argv),
                   environment=environment(), **(extra or {}))

    def write(self, entry: str, **fields) -> None:
        record = {"at": utc_now().isoformat(timespec="milliseconds"),
                  "run_id": self.run_id, "job": self.job, "entry": entry, **fields}
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, default=str) + "\n")
        if not self.quiet:
            summary = ", ".join(f"{key}={value}" for key, value in fields.items()
                                if key != "environment")
            print(f"[{record['at']}] {self.job} {entry} {summary}", flush=True)

    @contextlib.contextmanager
    def stage(self, name: str, **fields):
        """Time a stage; on any error, log it and re-raise it with the stage name."""
        started = time.perf_counter()
        try:
            yield
        except Exception as error:
            self.write("stage_failed", stage=name, error=repr(error), **fields)
            raise RuntimeError(f"stage '{name}' failed: {error!r}") from error
        self.write("stage_done", stage=name,
                   seconds=round(time.perf_counter() - started, 3), **fields)

    @contextlib.contextmanager
    def errors_named(self, name: str, **fields):
        """For work that repeats every few seconds: log nothing on success, but
        on any error log it and re-raise it with the stage name."""
        try:
            yield
        except Exception as error:
            self.write("stage_failed", stage=name, error=repr(error), **fields)
            raise RuntimeError(f"stage '{name}' failed: {error!r}") from error
