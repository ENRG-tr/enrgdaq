import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import msgspec

from enrgdaq.cnc.handlers.req_reload_configs import ReqReloadConfigsHandler
from enrgdaq.cnc.models import CNCMessageReqReloadConfigs
from enrgdaq.daq.daq_job import build_daq_job, hash_config, load_daq_jobs
from enrgdaq.daq.models import DAQJobMessageStop
from enrgdaq.daq.reload import (
    ConfigSnapshot,
    find_unstable_paths,
    plan_reload,
    scan_config_dir,
)
from enrgdaq.models import (
    SupervisorConfig,
    SupervisorHotReloadConfig,
    SupervisorInfo,
)
from enrgdaq.supervisor import Supervisor


def make_config(rand_max: int = 100, unique_id: str | None = None) -> bytes:
    lines = ['daq_job_type = "DAQJobTest"', "rand_min = 1", f"rand_max = {rand_max}"]
    if unique_id is not None:
        lines.append(f'daq_job_unique_id = "{unique_id}"')
    lines += ["", "[store_config.csv]", 'file_path = "test.csv"']
    return ("\n".join(lines) + "\n").encode()


class FakeProcess:
    """Stands in for multiprocessing.Process."""

    def __init__(self):
        self.alive = True
        self.terminated = False
        self.killed = False
        self.ignore_terminate = False

    def is_alive(self):
        return self.alive

    def terminate(self):
        self.terminated = True
        if not self.ignore_terminate:
            self.alive = False

    def kill(self):
        self.killed = True
        self.alive = False

    def join(self, timeout=None):
        pass


def fake_start_daq_job(daq_job_process):
    daq_job_process.process = FakeProcess()
    daq_job_process.daq_job_info = MagicMock(
        unique_id=f"job-{daq_job_process.instance_id}"
    )
    return daq_job_process


class ConfigDirTestCase(unittest.TestCase):
    def setUp(self):
        self.config_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.config_dir)

    def write(self, name: str, content: bytes) -> str:
        path = os.path.abspath(os.path.join(self.config_dir, name))
        with open(path, "wb") as f:
            f.write(content)
        return path


class TestReloadHelpers(ConfigDirTestCase):
    def setUp(self):
        super().setUp()
        self.info = SupervisorInfo(supervisor_id="test")

    def job_for(self, path: str, content: bytes):
        return build_daq_job(content, self.info, config_path=path)

    def test_load_daq_jobs_tracks_config_file(self):
        path = self.write("a.toml", make_config())
        self.write("supervisor.toml", b"[info]\nsupervisor_id = 'x'\n")

        jobs = load_daq_jobs(self.config_dir, self.info)

        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0].config_path, path)
        self.assertEqual(jobs[0].config_hash, hash_config(make_config()))

    def test_load_daq_jobs_skip_invalid(self):
        self.write("good.toml", make_config())
        self.write("bad.toml", b"daq_job_type = ")

        with self.assertRaises(msgspec.DecodeError):
            load_daq_jobs(self.config_dir, self.info)

        with patch("enrgdaq.daq.daq_job.logging"):
            jobs = load_daq_jobs(self.config_dir, self.info, skip_invalid=True)
        self.assertEqual(len(jobs), 1)

    def test_scan_config_dir_skips_supervisor_config(self):
        path = self.write("a.toml", make_config())
        self.write("supervisor.toml", b"")
        self.write("notes.txt", b"")

        snapshots = scan_config_dir(self.config_dir)

        self.assertEqual(list(snapshots), [path])
        self.assertEqual(snapshots[path].hash, hash_config(make_config()))

    def test_plan_reload(self):
        unchanged = self.write("unchanged.toml", make_config(1))
        changed = self.write("changed.toml", make_config(2))
        removed = self.write("removed.toml", make_config(3))
        managed = [
            self.job_for(unchanged, make_config(1)),
            self.job_for(changed, make_config(2)),
            self.job_for(removed, make_config(3)),
        ]
        # Jobs that did not come from a file are never touched
        custom = build_daq_job(make_config(), self.info)
        managed.append(custom)

        os.remove(removed)
        self.write("changed.toml", make_config(20))
        added = self.write("added.toml", make_config(4))

        plan = plan_reload(managed, scan_config_dir(self.config_dir))

        self.assertEqual([s.path for s in plan.added], [added])
        self.assertEqual(
            [(p.config_path, s.path) for p, s in plan.changed], [(changed, changed)]
        )
        self.assertEqual([p.config_path for p in plan.removed], [removed])

    def test_plan_reload_rename_is_remove_and_add(self):
        old = self.write("old.toml", make_config())
        managed = [self.job_for(old, make_config())]
        os.rename(old, os.path.join(self.config_dir, "new.toml"))

        plan = plan_reload(managed, scan_config_dir(self.config_dir))

        self.assertEqual(len(plan.added), 1)
        self.assertEqual(plan.removed, managed)

    def test_plan_reload_ignore_paths(self):
        path = self.write("a.toml", make_config(1))
        managed = [self.job_for(path, make_config(1))]
        on_disk = {
            path: ConfigSnapshot(path, make_config(2), hash_config(make_config(2)))
        }

        self.assertTrue(plan_reload(managed, on_disk, {path}).is_empty())
        self.assertTrue(plan_reload(managed, {}, {path}).is_empty())

    def test_find_unstable_paths(self):
        self.assertEqual(find_unstable_paths(None, {"a": "1"}), {"a"})
        self.assertEqual(
            find_unstable_paths(
                {"same": "1", "changed": "1", "gone": "1"},
                {"same": "1", "changed": "2", "new": "1"},
            ),
            {"changed", "gone", "new"},
        )


@patch("enrgdaq.supervisor.start_daq_job", side_effect=fake_start_daq_job)
@patch(
    "enrgdaq.supervisor.start_daq_jobs",
    side_effect=lambda jobs: [fake_start_daq_job(j) for j in jobs],
)
class TestSupervisorHotReload(ConfigDirTestCase):
    def setUp(self):
        super().setUp()
        self.job_a = self.write("a.toml", make_config(1))
        self.supervisor = Supervisor(
            config=SupervisorConfig(
                info=SupervisorInfo(supervisor_id="test"),
                hot_reload=SupervisorHotReloadConfig(
                    enabled=True, poll_interval_seconds=0, stop_timeout_seconds=10
                ),
            ),
            daq_job_config_path=self.config_dir,
        )
        self.supervisor._logger = MagicMock()
        self.supervisor.message_broker = MagicMock()

    def start(self):
        self.supervisor.start_daq_job_processes([])

    def job(self, path):
        jobs = [p for p in self.supervisor.daq_job_processes if p.config_path == path]
        self.assertLessEqual(len(jobs), 1)
        return jobs[0] if jobs else None

    def exit(self, process):
        process.process.alive = False

    def poll(self, times=2):
        """Polls twice so the debounce sees the files as stable."""
        for _ in range(times):
            self.supervisor.loop()

    def test_add_file_starts_job(self, *_):
        self.start()
        job_b = self.write("b.toml", make_config(2))

        self.supervisor.loop()
        self.assertIsNone(self.job(job_b), "should wait until the file is stable")
        self.supervisor.loop()

        self.assertIsNotNone(self.job(job_b))
        self.assertEqual(self.supervisor.last_reload.added, [job_b])

    def test_change_file_restarts_job_after_old_one_exits(self, *_):
        self.start()
        old = self.job(self.job_a)
        self.write("a.toml", make_config(50))

        self.poll()

        self.assertTrue(old.stop_requested)
        stop_msg = self.supervisor.message_broker.send.call_args[0][0]
        self.assertIsInstance(stop_msg, DAQJobMessageStop)
        self.assertIs(self.job(self.job_a), old, "new job must wait for the old one")

        self.exit(old)
        self.supervisor.loop()

        new = self.job(self.job_a)
        self.assertIsNot(new, old)
        self.assertEqual(new.config.rand_max, 50)
        self.assertEqual(
            self.supervisor.restart_schedules, [], "old job is not restarted"
        )

    def test_remove_file_stops_job_without_restart(self, *_):
        self.start()
        old = self.job(self.job_a)
        os.remove(self.job_a)

        self.poll()
        self.exit(old)
        self.supervisor.loop()

        self.assertEqual(self.supervisor.daq_job_processes, [])
        self.assertEqual(self.supervisor.restart_schedules, [])
        self.assertEqual(self.supervisor.last_reload.removed, [self.job_a])

    def test_invalid_file_keeps_old_job(self, *_):
        self.start()
        old = self.job(self.job_a)
        self.write("a.toml", b"daq_job_type = ")

        self.poll()

        self.assertFalse(old.stop_requested)
        self.assertIs(self.job(self.job_a), old)
        self.assertIn(self.job_a, self.supervisor.last_reload.errors)

        # Reported once, not on every poll
        self.supervisor._logger.error.reset_mock()
        self.poll()
        self.supervisor._logger.error.assert_not_called()

        # Fixing the file applies it
        self.write("a.toml", make_config(7))
        self.poll()
        self.exit(old)
        self.supervisor.loop()
        self.assertEqual(self.job(self.job_a).config.rand_max, 7)

    def test_invalid_file_at_startup_is_skipped(self, *_):
        self.write("bad.toml", b"daq_job_type = ")
        with patch("enrgdaq.daq.daq_job.logging"):
            self.start()
        self.assertIsNotNone(self.job(self.job_a))

    def test_job_that_ignores_stop_is_terminated(self, *_):
        self.start()
        old = self.job(self.job_a)
        self.write("a.toml", make_config(50))
        self.poll()

        self.supervisor.loop()
        self.assertFalse(old.process.terminated)

        self.supervisor._pending_stops[0].deadline = datetime.now() - timedelta(
            seconds=1
        )
        self.supervisor.loop()

        self.assertTrue(old.process.terminated)
        self.assertEqual(self.job(self.job_a).config.rand_max, 50)

    def test_crashed_job_waiting_for_restart_is_replaced(self, *_):
        self.start()
        old = self.job(self.job_a)
        self.exit(old)
        self.supervisor.loop()
        self.assertEqual(len(self.supervisor.restart_schedules), 1)

        self.write("a.toml", make_config(50))
        self.poll()

        self.assertEqual(self.supervisor.restart_schedules, [])
        self.assertEqual(self.job(self.job_a).config.rand_max, 50)

    def test_duplicate_unique_id_is_rejected(self, *_):
        self.write("a.toml", make_config(1, unique_id="dup"))
        self.start()
        job_b = self.write("b.toml", make_config(2, unique_id="dup"))

        self.poll()

        self.assertIsNone(self.job(job_b))
        self.assertIn(job_b, self.supervisor.last_reload.errors)

    def test_dry_run_changes_nothing(self, *_):
        self.start()
        old = self.job(self.job_a)
        self.write("a.toml", make_config(50))
        job_b = self.write("b.toml", make_config(2))

        result = self.supervisor.reload_configs(dry_run=True)

        self.assertEqual(result.changed, [self.job_a])
        self.assertEqual(result.added, [job_b])
        self.assertFalse(old.stop_requested)
        self.assertEqual(len(self.supervisor.daq_job_processes), 1)

    def test_manual_reload_does_not_debounce(self, *_):
        self.start()
        job_b = self.write("b.toml", make_config(2))

        self.supervisor.reload_configs()

        self.assertIsNotNone(self.job(job_b))

    def test_manually_stopped_job_stays_stopped_until_file_changes(self, *_):
        self.start()
        old = self.job(self.job_a)
        self.supervisor.mark_daq_job_stopped_manually(old)
        self.supervisor.daq_job_processes.remove(old)

        self.poll(3)
        self.assertIsNone(self.job(self.job_a))

        self.write("a.toml", make_config(9))
        self.poll()
        self.assertEqual(self.job(self.job_a).config.rand_max, 9)

    def test_custom_jobs_are_left_alone(self, *_):
        self.start()
        custom = build_daq_job(make_config(), SupervisorInfo(supervisor_id="test"))
        self.supervisor.start_daq_job_processes([custom])

        self.poll()

        self.assertFalse(custom.stop_requested)
        self.assertIn(custom, self.supervisor.daq_job_processes)

    def test_disabled_does_not_poll(self, *_):
        self.supervisor.config.hot_reload.enabled = False
        self.start()
        self.write("b.toml", make_config(2))

        self.poll()

        self.assertEqual(len(self.supervisor.daq_job_processes), 1)

    def test_supervisor_config_change_is_reported(self, *_):
        self.start()
        self.write("supervisor.toml", b"[info]\nsupervisor_id = 'x'\n")

        result = self.supervisor.reload_configs()

        self.assertTrue(result.supervisor_config_changed)
        self.assertEqual(self.supervisor.daq_job_processes[0].config_path, self.job_a)

    def test_status_includes_last_reload(self, *_):
        self.start()
        self.write("b.toml", make_config(2))
        self.supervisor.reload_configs()

        status = self.supervisor.get_status()

        self.assertEqual(status.last_reload, self.supervisor.last_reload)


class TestReqReloadConfigsHandler(unittest.TestCase):
    def test_handle(self):
        cnc = MagicMock()
        cnc.supervisor.reload_configs.return_value = MagicMock(
            added=["a"], changed=[], removed=[], errors={}
        )
        handler = ReqReloadConfigsHandler(cnc)

        response, _ = handler.handle(b"id", CNCMessageReqReloadConfigs(dry_run=True))

        cnc.supervisor.reload_configs.assert_called_once_with(dry_run=True)
        self.assertTrue(response.success)
        self.assertIn("1 added", response.message)

    def test_handle_error(self):
        cnc = MagicMock()
        cnc.supervisor.reload_configs.side_effect = RuntimeError("boom")
        handler = ReqReloadConfigsHandler(cnc)
        handler._logger = MagicMock()

        response, _ = handler.handle(b"id", CNCMessageReqReloadConfigs())

        self.assertFalse(response.success)
        self.assertIn("boom", response.message)


if __name__ == "__main__":
    unittest.main()
