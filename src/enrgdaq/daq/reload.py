"""
Pure helpers for hot reloading DAQ job configs.

The supervisor scans the config directory, compares what is on disk with the
jobs it manages and turns the difference into a `ReloadPlan`. Nothing in this
module starts or stops processes, so it can be tested without a supervisor.
"""

import logging
from dataclasses import dataclass, field

from enrgdaq.daq.base import DAQJobProcess
from enrgdaq.daq.daq_job import hash_config, list_daq_job_config_files

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ConfigSnapshot:
    """One DAQ job config file as read from disk."""

    path: str
    raw: bytes
    hash: str


@dataclass
class ReloadPlan:
    """The difference between the managed jobs and the config files on disk."""

    added: list[ConfigSnapshot] = field(default_factory=list)
    changed: list[tuple[DAQJobProcess, ConfigSnapshot]] = field(default_factory=list)
    removed: list[DAQJobProcess] = field(default_factory=list)

    def is_empty(self) -> bool:
        return not (self.added or self.changed or self.removed)


def scan_config_dir(job_config_dir: str) -> dict[str, ConfigSnapshot]:
    """
    Reads every DAQ job config file in `job_config_dir`.

    Files that cannot be read (e.g. deleted between listing and reading) are skipped.

    Returns:
        dict[str, ConfigSnapshot]: Snapshots keyed by absolute file path.
    """
    snapshots: dict[str, ConfigSnapshot] = {}
    for path in list_daq_job_config_files(job_config_dir):
        try:
            with open(path, "rb") as f:
                raw = f.read()
        except OSError as e:
            logger.debug(f"Could not read DAQ job config '{path}': {e}")
            continue
        snapshots[path] = ConfigSnapshot(path=path, raw=raw, hash=hash_config(raw))
    return snapshots


def find_unstable_paths(
    previous: dict[str, str] | None, current: dict[str, str]
) -> set[str]:
    """
    Returns the paths whose presence or contents changed between two scans.

    Hot reload waits until a file looks the same on two scans in a row, so a file
    that an editor or `scp` is still writing (or briefly renames away) is not acted on.

    Args:
        previous (dict[str, str] | None): path -> hash from the previous scan, None if there was none.
        current (dict[str, str]): path -> hash from the current scan.
    """
    if previous is None:
        return set(current)
    unstable = set(previous) ^ set(current)
    unstable.update(
        path for path in set(previous) & set(current) if previous[path] != current[path]
    )
    return unstable


def plan_reload(
    managed: list[DAQJobProcess],
    on_disk: dict[str, ConfigSnapshot],
    ignore_paths: set[str] | None = None,
) -> ReloadPlan:
    """
    Compares managed jobs with the config files on disk.

    The file path is the identity of a job: a renamed file counts as one job
    removed and one added. Jobs without a `config_path` (e.g. started through
    the CNC `run_custom_daqjob` command) are never part of the plan.

    Args:
        managed (list[DAQJobProcess]): Jobs the supervisor currently manages.
        on_disk (dict[str, ConfigSnapshot]): Result of `scan_config_dir`.
        ignore_paths (set[str] | None): Paths to leave alone this time (see `find_unstable_paths`).
    """
    ignore_paths = ignore_paths or set()
    plan = ReloadPlan()

    managed_by_path: dict[str, DAQJobProcess] = {}
    for process in managed:
        if process.config_path is None or process.config_path in ignore_paths:
            continue
        managed_by_path[process.config_path] = process

    for path, snapshot in on_disk.items():
        if path in ignore_paths:
            continue
        process = managed_by_path.get(path)
        if process is None:
            plan.added.append(snapshot)
        elif process.config_hash != snapshot.hash:
            plan.changed.append((process, snapshot))

    for path, process in managed_by_path.items():
        if path not in on_disk:
            plan.removed.append(process)

    return plan
