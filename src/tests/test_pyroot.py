"""ROOT-optional tests for the generic PyROOT store."""

# ruff: noqa: BLE001, S110

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = None
ROOT_ERROR = None
try:
    import ROOT
    ROOT.gROOT.SetBatch(True)
except Exception as exc:  # pragma: no cover - depends on the machine
    ROOT_ERROR = exc

import pyarrow as pa
import uproot

from enrgdaq.daq.base import DAQJob
from enrgdaq.daq.store.models import DAQJobMessageStorePyArrow, DAQJobStoreConfig
from enrgdaq.models import SupervisorInfo
from enrgdaq.utils.test import UNIT_TESTING_ENV_VAR

STORE_MODULE = "enrgdaq.daq.jobs.store.pyroot"
STORE_ERROR = None
try:
    from enrgdaq.daq.jobs.store.pyroot import (
        DAQJobStorePyROOT,
        DAQJobStorePyROOTConfig,
    )
    from enrgdaq.daq.store.models import DAQJobStoreConfigPyROOT
except Exception as exc:
    STORE_ERROR = exc

FIXTURE = Path(__file__).resolve().parents[2] / "mustafa-hoca-proposal/run_999999_raw.root"

# (branch, Arrow type, expected native ROOT/uproot type)
EVENT_COLUMNS = [
    ("eventCounter", pa.uint32(), "uint32_t"),
    ("triggerTimeTag", pa.uint32(), "uint32_t"),
    ("triggerTimeNs", pa.uint64(), "uint64_t"),
    ("pcTimeNs", pa.uint64(), "uint64_t"),
    ("boardId", pa.uint32(), "uint32_t"),
    ("pattern", pa.uint32(), "uint32_t"),
    ("channelMask", pa.uint32(), "uint32_t"),
    ("nChannels", pa.uint32(), "uint32_t"),
    ("channelId", pa.list_(pa.uint8()), "std::vector<uint8_t>"),
    ("channelNSamplesDigitizer", pa.list_(pa.uint32()), "std::vector<uint32_t>"),
    ("channelNSamples", pa.list_(pa.uint32()), "std::vector<uint32_t>"),
    ("sampleValueAdc", pa.list_(pa.uint16()), "std::vector<uint16_t>"),
]
EVENT_TYPES = {name: typename for name, _, typename in EVENT_COLUMNS}


def event(counter, ids, samples, adc):
    return {
        "eventCounter": counter,
        "triggerTimeTag": counter * 1000,
        "triggerTimeNs": counter * 1_000_000_000,
        "pcTimeNs": 1_793_000_000_000_000_000 + counter,
        "boardId": 0,
        "pattern": counter % 2,
        "channelMask": (1 << len(ids)) - 1,
        "nChannels": len(ids),
        "channelId": ids,
        "channelNSamplesDigitizer": samples,
        "channelNSamples": samples,
        "sampleValueAdc": adc,
    }


EVENT_ROWS = [
    event(100, [0, 1], [3, 2], [10, 11, 12, 20, 21]),
    event(101, [2], [0], []),
    event(102, [0, 1], [1, 3], [65535, 0, 1, 2]),
]


def events_table(rows):
    return pa.table(
        {name: pa.array([row[name] for row in rows], type=t) for name, t, _ in EVENT_COLUMNS}
    )


def run_info_table():
    return pa.table(
        {
            "runNumber": pa.array([999999], pa.uint32()),
            "runType": pa.array(["physics"], pa.string()),
            "startTimeUnixNs": pa.array([1_793_000_000_000_000_000], pa.uint64()),
            "filterEnabled": pa.array([True], pa.bool_()),
            "pmtId": pa.array([["PMT0", "PMT1"]], pa.list_(pa.string())),
            "dcOffsetDacSet": pa.array([[4096, 4097]], pa.list_(pa.uint16())),
            "emptyValues": pa.array([[]], pa.list_(pa.uint32())),
        }
    )


def summary_table(events_written):
    return pa.table(
        {
            "nEventsWritten": pa.array([events_written], pa.uint64()),
            "endReason": pa.array(["normal"], pa.string()),
        }
    )


def list_values(tree, name):
    return [list(value) for value in tree[name].array(library="np")]


def fixture_events_table():
    with uproot.open(FIXTURE) as root_file:
        tree = root_file["events"]
        columns = {}
        for name, arrow_type, _ in EVENT_COLUMNS:
            values = tree[name].array(library="np")
            columns[name] = pa.array(
                [list(value) for value in values]
                if pa.types.is_list(arrow_type)
                else values.tolist(),
                type=arrow_type,
            )
        return pa.table(columns)


class PyROOTStoreTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if ROOT is None:
            raise unittest.SkipTest(f"PyROOT is not available: {ROOT_ERROR}")
        if STORE_ERROR is not None:
            raise RuntimeError(f"Could not import {STORE_MODULE}") from STORE_ERROR

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.env = patch.dict(os.environ, {UNIT_TESTING_ENV_VAR: "True"})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.threads = patch.multiple(
            DAQJob,
            _consume_thread_func=lambda self: None,
            _publish_thread_func=lambda self: None,
            _report_thread_func=lambda self: None,
        )
        self.threads.start()
        self.addCleanup(self.threads.stop)

    def make_store(self):
        store = DAQJobStorePyROOT(
            DAQJobStorePyROOTConfig(daq_job_type="DAQJobStorePyROOT", out_dir=self.tmp.name),
            supervisor_info=SupervisorInfo(supervisor_id="test"),
        )
        self.addCleanup(self.free_store, store)
        return store

    @staticmethod
    def free_store(store):
        try:
            store.free()
        except Exception:
            pass

    def path(self, name="run.root"):
        return Path(self.tmp.name) / name

    def send(self, store, table, *, file_path="run.root", tree_name="events",
             text_objects=None, expected_entries=None, close_file=False):
        config = DAQJobStoreConfigPyROOT(
            file_path=file_path,
            tree_name=tree_name,
            text_objects=text_objects or {},
            expected_entries=expected_entries or {},
            close_file=close_file,
        )
        message = DAQJobMessageStorePyArrow(
            store_config=DAQJobStoreConfig(pyroot=config), table=table
        )
        return store.handle_message(message)

    def rejected(self, store, table, **kwargs):
        try:
            accepted = self.send(store, table, **kwargs)
        except Exception:
            return
        self.assertFalse(accepted, "message should be rejected")

    @staticmethod
    def keys(root_file):
        return {key.split(";")[0] for key in root_file}

    def test_full_run_layout_in_one_file(self):
        store = self.make_store()
        config_text = "# test config\nrecord_length = 4096\n"
        description = "eventCounter is a uint32 event number\n"
        self.assertTrue(self.send(store, run_info_table(), tree_name="runInfo",
            text_objects={"daqConfig": config_text, "formatDescription": description}))
        for batch in (EVENT_ROWS[:2], EVENT_ROWS[2:]):
            self.assertTrue(self.send(store, events_table(batch)))
        empty = pa.table({"value": pa.array([], pa.uint32()),
                          "names": pa.array([], pa.list_(pa.string()))})
        self.assertTrue(self.send(store, empty, tree_name="empty"))
        self.assertTrue(self.send(store, summary_table(len(EVENT_ROWS)), tree_name="runSummary",
            expected_entries={"runInfo": 1, "events": len(EVENT_ROWS)}, close_file=True))
        store.free()

        with uproot.open(self.path()) as root_file:
            self.assertTrue({"runInfo", "events", "empty", "runSummary", "daqConfig",
                             "formatDescription"} <= self.keys(root_file))
            events = root_file["events"]
            self.assertEqual(events.num_entries, len(EVENT_ROWS))
            self.assertEqual(dict(events.typenames()), EVENT_TYPES)
            for name in ("eventCounter", "triggerTimeNs", "pcTimeNs"):
                self.assertEqual(events[name].array(library="np").tolist(),
                                 [row[name] for row in EVENT_ROWS])
            for name in ("channelId", "sampleValueAdc", "channelNSamples"):
                self.assertEqual(list_values(events, name),
                                 [row[name] for row in EVENT_ROWS])

            run_info = root_file["runInfo"]
            for name, typename in {"runType": "std::string", "startTimeUnixNs": "uint64_t",
                "filterEnabled": "bool", "pmtId": "std::vector<std::string>",
                "dcOffsetDacSet": "std::vector<uint16_t>",
                "emptyValues": "std::vector<uint32_t>"}.items():
                self.assertEqual(run_info[name].typename, typename)
            self.assertEqual(run_info["filterEnabled"].array(library="np").tolist(), [True])
            self.assertEqual(list_values(run_info, "pmtId"), [["PMT0", "PMT1"]])
            self.assertEqual(list_values(run_info, "dcOffsetDacSet"), [[4096, 4097]])

            empty_tree = root_file["empty"]
            self.assertEqual(empty_tree.num_entries, 0)
            self.assertEqual(empty_tree["value"].typename, "uint32_t")
            self.assertEqual(empty_tree["names"].typename, "std::vector<std::string>")
            self.assertEqual(root_file["runSummary"]["endReason"].array(library="np").tolist(),
                             ["normal"])
            self.assertEqual(str(root_file["daqConfig"]).strip(), config_text.strip())
            self.assertEqual(str(root_file["formatDescription"]).strip(),
                             description.strip())

    def test_arbitrary_names(self):
        store = self.make_store()
        self.assertTrue(self.send(store, pa.table({"started": pa.array([1], pa.uint32())}),
                                  tree_name="startInfo", text_objects={"notes": "hello"}))
        self.assertTrue(self.send(store, pa.table({"v": pa.array([[1, 2]], pa.list_(pa.uint16()))}),
                                  tree_name="samples"))
        self.assertTrue(self.send(store, pa.table({"ok": pa.array([True], pa.bool_())}),
            tree_name="finish", expected_entries={"startInfo": 1, "samples": 1},
            close_file=True))
        store.free()
        with uproot.open(self.path()) as root_file:
            self.assertEqual(self.keys(root_file), {"startInfo", "samples", "finish", "notes"})
            self.assertEqual(root_file["samples"].num_entries, 1)
            self.assertEqual(str(root_file["notes"]), "hello")

    def test_no_cross_file_clobber(self):
        store = self.make_store()
        self.assertTrue(self.send(store, pa.table({"v": pa.array([1, 2], pa.uint32())}),
                                  file_path="first.root", text_objects={"notes": "first"}))
        self.assertTrue(self.send(store, pa.table({"v": pa.array([10], pa.uint32())}),
                                  file_path="second.root"))
        store.free()
        with uproot.open(self.path("first.root")) as first, \
                uproot.open(self.path("second.root")) as second:
            self.assertEqual(first["events"]["v"].array(library="np").tolist(), [1, 2])
            self.assertEqual(second["events"]["v"].array(library="np").tolist(), [10])
            self.assertIn("notes", self.keys(first))
            self.assertNotIn("notes", self.keys(second))

    def test_existing_file_is_not_overwritten(self):
        target = self.path("existing.root")
        target.write_bytes(b"do not touch")
        store = self.make_store()
        self.assertTrue(self.send(store, pa.table({"v": pa.array([1], pa.uint32())}),
                                  file_path="existing.root"))
        store.free()
        self.assertEqual(target.read_bytes(), b"do not touch")
        alternate = list(self.path().parent.glob("existing_*.root"))
        self.assertTrue(alternate)
        with uproot.open(alternate[0]) as root_file:
            self.assertEqual(root_file["events"]["v"].array(library="np").tolist(), [1])

    def test_normal_cleanup_when_not_finalized(self):
        store = self.make_store()
        self.assertTrue(self.send(store, run_info_table(), tree_name="runInfo"))
        self.assertTrue(self.send(store, events_table(EVENT_ROWS)))
        store.free()
        with uproot.open(self.path()) as root_file:
            self.assertEqual(root_file["events"].num_entries, len(EVENT_ROWS))
            self.assertEqual(root_file["runInfo"].num_entries, 1)

    def test_finalization_guards(self):
        store = self.make_store()
        self.assertTrue(self.send(store, events_table(EVENT_ROWS[:2])))
        self.rejected(store, summary_table(2), tree_name="runSummary",
                      expected_entries={"events": 3}, close_file=True)
        store.free()
        with uproot.open(self.path()) as root_file:
            self.assertNotIn("runSummary", self.keys(root_file))
            self.assertEqual(root_file["events"].num_entries, 2)

        store = self.make_store()
        self.assertTrue(self.send(store, events_table(EVENT_ROWS[:2]), file_path="closed.root"))
        self.assertTrue(self.send(store, summary_table(2), file_path="closed.root",
            tree_name="runSummary", expected_entries={"events": 2}, close_file=True))
        self.rejected(store, pa.table({"v": pa.array([3], pa.uint32())}),
                      file_path="closed.root", tree_name="late")
        store.free()
        self.assertEqual(sorted(self.path().parent.glob("closed*.root")),
                         [self.path("closed.root")])
        with uproot.open(self.path("closed.root")) as root_file:
            self.assertEqual(root_file["events"].num_entries, 2)
            self.assertNotIn("late", self.keys(root_file))

    def test_rejects_nulls_unsupported_types_and_schema_drift(self):
        store = self.make_store()
        self.assertTrue(self.send(store, pa.table({"v": pa.array([1, 2], pa.uint32())}),
                                  tree_name="data"))
        self.rejected(store, pa.table({"v": pa.array([3, None], pa.uint32())}),
                      tree_name="data")
        self.rejected(store, pa.table({"v": pa.array([3], pa.uint32()),
            "nested": pa.array([[[1]]], pa.list_(pa.list_(pa.uint8())))}), tree_name="data")
        self.rejected(store, pa.table({"v": pa.array([3], pa.uint64())}), tree_name="data")
        store.free()
        with uproot.open(self.path()) as root_file:
            self.assertEqual(root_file["data"]["v"].typename, "uint32_t")
            self.assertEqual(root_file["data"].num_entries, 2)

    def test_real_supplied_fixture_roundtrip(self):
        if not FIXTURE.is_file():
            self.skipTest("mustafa-hoca-proposal fixture is not present")
        table = fixture_events_table()
        store = self.make_store()
        self.assertTrue(self.send(store, table))
        self.assertTrue(self.send(store, summary_table(table.num_rows), tree_name="runSummary",
            expected_entries={"events": table.num_rows}, close_file=True))
        store.free()
        with uproot.open(self.path()) as root_file:
            events = root_file["events"]
            self.assertEqual(events.num_entries, table.num_rows)
            self.assertEqual(dict(events.typenames()), EVENT_TYPES)
            self.assertEqual(list_values(events, "sampleValueAdc"),
                             table["sampleValueAdc"].to_pylist())
