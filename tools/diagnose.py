"""Read-only local diagnostic. Does not read credentials or make network requests."""

import json
import os
import platform
import shutil
import sqlite3
from pathlib import Path


def optional(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def main():
    with sqlite3.connect(":memory:") as db:
        try:
            db.execute("CREATE VIRTUAL TABLE probe USING fts5(title)")
            fts5 = True
        except sqlite3.Error:
            fts5 = False
    print(
        json.dumps(
            {
                "os": platform.system(),
                "arch": platform.machine(),
                "python": platform.python_version(),
                "sqlite": sqlite3.sqlite_version,
                "fts5": fts5,
                "visible_cpus": os.cpu_count(),
                "cpu_max": optional("/sys/fs/cgroup/cpu.max"),
                "memory_max": optional("/sys/fs/cgroup/memory.max"),
                "available_memory": next(
                    (
                        v
                        for v in (optional("/proc/meminfo") or "").splitlines()
                        if v.startswith("MemAvailable:")
                    ),
                    None,
                ),
                "free_disk_bytes": shutil.disk_usage(".").free,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
