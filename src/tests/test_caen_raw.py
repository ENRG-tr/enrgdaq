import ctypes as ct
import logging
import threading
import unittest
from datetime import datetime

import pyarrow as pa

from enrgdaq.daq.jobs.caen.digitizer import DAQJobCAENDigitizerConfig
from enrgdaq.daq.jobs.caen.digitizer_raw import (
    CHANNEL_COUNT,
    RAW_EVENT_SCHEMA,
    RawAcquisitionArgs,
    RawAcquisitionStats,
    RawEventHeader,
    RawWaveformBatch,
    build_run_info_table,
    build_run_summary_table,
    empty_events_table,
    resolve_raw_file_path,
    table_from_native_batch,
)
from enrgdaq.daq.models import DAQJobMessageStop
from enrgdaq.daq.store.models import (
    DAQJobStoreConfig,
    DAQJobStoreConfigPyROOT,
    DAQJobStoreConfigROOT,
)


class TestRawABI(unittest.TestCase):
    def test_ctypes_layout_matches_c(self):
        self.assertEqual(ct.sizeof(RawEventHeader), 72)
        self.assertEqual(RawEventHeader.trigger_time_ns.offset, 8)
        self.assertEqual(RawEventHeader.pc_time_ns.offset, 16)
        self.assertEqual(RawEventHeader.channel_n_samples.offset, 36)
        self.assertEqual(ct.sizeof(RawWaveformBatch), 24)
        self.assertEqual(ct.sizeof(RawAcquisitionStats), 56)
        self.assertEqual(ct.sizeof(RawAcquisitionArgs), 24)


class TestRawEvents(unittest.TestCase):
    def _batch(self):
        headers = (RawEventHeader * 1)()
        headers[0].event_counter = 100
        headers[0].trigger_time_tag = 1000
        headers[0].trigger_time_ns = 1_000_000_000
        headers[0].pc_time_ns = 2_000_000_000
        headers[0].board_id = 0
        headers[0].pattern = 3
        headers[0].channel_mask = 0b1001
        headers[0].channel_n_samples[0] = 3
        headers[0].channel_n_samples[3] = 2
        samples = (ct.c_uint16 * 5)(10, 11, 12, 20, 21)
        batch = RawWaveformBatch(
            event_count=1,
            sample_count=5,
            events=ct.cast(headers, ct.POINTER(RawEventHeader)),
            samples=ct.cast(samples, ct.POINTER(ct.c_uint16)),
        )
        return batch, samples

    def test_exact_event_schema(self):
        self.assertEqual(
            [(field.name, field.type) for field in RAW_EVENT_SCHEMA],
            [
                ("eventCounter", pa.uint32()),
                ("triggerTimeTag", pa.uint32()),
                ("boardId", pa.uint32()),
                ("pattern", pa.uint32()),
                ("channelMask", pa.uint32()),
                ("nChannels", pa.uint32()),
                ("triggerTimeNs", pa.uint64()),
                ("pcTimeNs", pa.uint64()),
                ("channelId", pa.list_(pa.uint8())),
                ("channelNSamplesDigitizer", pa.list_(pa.uint32())),
                ("channelNSamples", pa.list_(pa.uint32())),
                ("sampleValueAdc", pa.list_(pa.uint16())),
            ],
        )

    def test_native_batch_is_copied_and_typed(self):
        batch, samples = self._batch()
        table, event_count, sample_count = table_from_native_batch(ct.pointer(batch))
        self.assertEqual((event_count, sample_count), (1, 5))
        self.assertEqual(table.schema, RAW_EVENT_SCHEMA)
        self.assertEqual(
            table.to_pylist(),
            [
                {
                    "eventCounter": 100,
                    "triggerTimeTag": 1000,
                    "boardId": 0,
                    "pattern": 3,
                    "channelMask": 9,
                    "nChannels": 2,
                    "triggerTimeNs": 1_000_000_000,
                    "pcTimeNs": 2_000_000_000,
                    "channelId": [0, 3],
                    "channelNSamplesDigitizer": [3, 2],
                    "channelNSamples": [3, 2],
                    "sampleValueAdc": [10, 11, 12, 20, 21],
                }
            ],
        )
        samples[0] = 999
        self.assertEqual(
            table.column("sampleValueAdc").to_pylist(), [[10, 11, 12, 20, 21]]
        )

    def test_bad_sample_count_is_rejected(self):
        batch, _ = self._batch()
        batch.sample_count = 4
        with self.assertRaises(ValueError):
            table_from_native_batch(ct.pointer(batch))

    def test_empty_events_table_is_typed(self):
        table = empty_events_table()
        self.assertEqual(table.num_rows, 0)
        self.assertEqual(table.schema, RAW_EVENT_SCHEMA)


class TestRawMetadata(unittest.TestCase):
    def test_run_info_omits_unavailable_values(self):
        table = build_run_info_table(
            {
                "formatVersion": 1,
                "runNumber": 1,
                "runType": "physics",
                "startTimeUnixNs": 123,
                "filterEnabled": False,
                "timeTagLsbNs": 8.0,
                "channelId": list(range(CHANNEL_COUNT)),
            }
        )
        self.assertEqual(table.num_rows, 1)
        self.assertEqual(table.schema.field("runNumber").type, pa.uint32())
        self.assertEqual(table.schema.field("timeTagLsbNs").type, pa.float32())
        self.assertNotIn("operatorName", table.schema.names)
        for column in table.columns:
            self.assertEqual(column.null_count, 0)

    def test_summary_uses_written_counts(self):
        table = build_run_summary_table(
            {
                "stopTimeUnixNs": 123,
                "nEventsRead": 10,
                "nEventsWritten": 9,
                "nEventsLostByCounter": 1,
                "nEventsDroppedByDaq": 0,
                "nSamplesWritten": 90,
                "nSamplesDropped": 10,
                "nChannelRecordsTruncated": 0,
                "nChannelRecordsAtAdcLimit": 2,
                "nReadoutErrors": 0,
                "endReason": "normal",
            }
        )
        self.assertEqual(table.to_pylist()[0]["nEventsWritten"], 9)
        self.assertEqual(table.to_pylist()[0]["nSamplesWritten"], 90)

    def test_run_path_is_resolved_once(self):
        self.assertEqual(
            resolve_raw_file_path("run_{run_number:06d}_raw.root", 7, False),
            "run_000007_raw.root",
        )
        self.assertEqual(
            resolve_raw_file_path(
                "fixed.root", 7, True, now=datetime(2026, 1, 2, 23, 59)
            ),
            "2026-01-02_fixed.root",
        )


class TestRawLifecycle(unittest.TestCase):
    def _job(self):
        from enrgdaq.daq.jobs.caen.digitizer import DAQJobCAENDigitizer

        job = object.__new__(DAQJobCAENDigitizer)
        job._raw_active = False
        job._raw_stop_event = threading.Event()
        job._sw_trigger_stop_event = threading.Event()
        job._raw_stop_reason = None
        job._raw_c_active = False
        job._raw_c_returned = True
        job._raw_lib_available = False
        job._sw_trigger_thread = None
        job._writer_thread = None
        job._writer_queue = None
        job._lib = None
        job._device = None
        job._has_been_freed = True
        job._logger = logging.getLogger("test_caen_raw")
        return job

    def test_stop_is_intercepted_before_base_free(self):
        class Lib:
            stopped = 0

            def stop_raw_acquisition(self):
                self.stopped += 1

        job = self._job()
        job._raw_active = True
        job._raw_c_active = True
        job._raw_c_returned = False
        job._raw_lib_available = True
        job._lib = Lib()
        job._has_been_freed = False
        self.assertTrue(job.handle_message(DAQJobMessageStop(reason="done")))
        self.assertTrue(job._raw_stop_event.is_set())
        self.assertEqual(job._raw_stop_reason, "done")
        self.assertEqual(job._lib.stopped, 1)
        self.assertFalse(job._has_been_freed)

    def test_final_config_uses_expected_entries_and_close(self):
        job = self._job()
        job._raw_root_template = DAQJobStoreConfigPyROOT(
            file_path="run_000001_raw.root", tree_name="events"
        )
        root = job._raw_replace_root(
            tree_name="runSummary",
            expected_entries={"runInfo": 1, "events": 5},
            close_file=True,
        )
        self.assertEqual(root.tree_name, "runSummary")
        self.assertEqual(root.expected_entries, {"runInfo": 1, "events": 5})
        self.assertTrue(root.close_file)

    def test_run_info_uses_available_readbacks(self):
        from types import SimpleNamespace

        job = self._job()
        job.config = DAQJobCAENDigitizerConfig(
            daq_job_type="DAQJobCAENDigitizer",
            connection_type="USB",
            link_number="0",
            run_number=3,
            run_type="physics",
            record_length=512,
            post_trigger_size=75,
            channel_enable_mask=0xFF,
            channel_self_trigger_threshold_mv=30,
            channel_self_trigger_channel_mask=0b11,
            channel_dc_offsets={channel: 4096 for channel in range(8)},
            operator="op",
            run_note="note",
        )
        job._raw_started_utc_ns = 123
        job._raw_des_mode_readback = 0
        job.board_info = SimpleNamespace(
            channels=8,
            adc_n_bits=10,
            model_name="VX1751",
            serial_number=42,
            roc_firmware_rel="1.2",
            amc_firmware_rel="3.4",
        )

        class Device:
            def get_record_length(self):
                return 512

            def get_post_trigger_size(self):
                return 75

            def get_channel_enable_mask(self):
                return 0xFF

            def get_channel_dc_offset(self, channel):
                return 4096 + channel

            def get_channel_trigger_threshold(self, channel):
                return 975 + channel

            def get_trigger_polarity(self, channel):
                return job.config.trigger_polarity

        values = job._collect_raw_run_info(Device())
        table = build_run_info_table(values)
        self.assertEqual(table.num_rows, 1)
        self.assertEqual(table.to_pylist()[0]["recordLengthReadback"], 512)
        self.assertEqual(table.to_pylist()[0]["dcOffsetDacReadback"][0], 4096)
        self.assertEqual(table.to_pylist()[0]["triggerThresholdAdcReadback"][0], 975)
        self.assertEqual(table.to_pylist()[0]["operatorName"], "op")
        self.assertEqual(table.to_pylist()[0]["unavailableReadbacks"], [])

    def test_summary_gates_on_written_event_count(self):
        job = self._job()
        job.config = DAQJobCAENDigitizerConfig(
            daq_job_type="DAQJobCAENDigitizer",
            connection_type="USB",
            link_number="0",
            run_number=9,
            run_type="physics",
        )
        job._raw_active = True
        job._raw_run_info_sent = True
        job._raw_summary_sent = False
        job._raw_empty_events_sent = True
        job._raw_root_template = DAQJobStoreConfigPyROOT(
            file_path="run_000009_raw.root", tree_name="events"
        )
        job._raw_target_local_supervisor = True
        job._raw_stats = RawAcquisitionStats(
            events_read=3,
            events_lost_by_counter=1,
            events_dropped=1,
            samples_read=6,
            samples_dropped=1,
            channel_records_at_adc_limit=2,
            readout_errors=0,
        )
        job._raw_c_returned = True
        job._raw_c_return_code = 0
        job._raw_events_emitted = 2
        job._raw_samples_emitted = 5
        job._raw_started_utc_ns = 100
        job._raw_ended_utc_ns = 200
        job._raw_callback_error = False
        job._raw_run_error = False
        messages = []
        job._put_message_out = lambda message, use_shm=False: messages.append(message)

        job._finalize_raw_output()

        self.assertEqual(len(messages), 1)
        message = messages[0]
        config = message.store_config.pyroot
        self.assertEqual(config.file_path, "run_000009_raw.root")
        self.assertEqual(config.tree_name, "runSummary")
        self.assertEqual(config.expected_entries, {"runInfo": 1, "events": 2})
        self.assertTrue(config.close_file)
        self.assertTrue(message.store_config.target_local_supervisor)
        row = message.table.to_pylist()[0]
        self.assertEqual(row["nEventsWritten"], 2)
        self.assertEqual(row["nSamplesWritten"], 5)
        self.assertEqual(row["nEventsDroppedByDaq"], 1)
        self.assertEqual(row["endReason"], "normal")

    def test_conflicting_legacy_outputs_are_rejected(self):
        job = self._job()
        job._raw_config_warnings = []
        config = DAQJobCAENDigitizerConfig(
            daq_job_type="DAQJobCAENDigitizer",
            connection_type="USB",
            link_number="0",
            run_number=1,
            waveform_store_config=DAQJobStoreConfig(
                pyroot=DAQJobStoreConfigPyROOT(file_path="run.root"),
                root=DAQJobStoreConfigROOT(
                    file_path="legacy.root", add_date=False, tree_name="events"
                ),
            ),
        )
        with self.assertRaises(ValueError):
            job._prepare_raw_config(config, config.waveform_store_config.pyroot)

    def test_run_number_is_required(self):
        job = self._job()
        job._raw_config_warnings = []
        config = DAQJobCAENDigitizerConfig(
            daq_job_type="DAQJobCAENDigitizer",
            connection_type="USB",
            link_number="0",
            waveform_store_config=DAQJobStoreConfig(
                pyroot=DAQJobStoreConfigPyROOT(file_path="run.root")
            ),
        )
        with self.assertRaises(ValueError):
            job._prepare_raw_config(config, config.waveform_store_config.pyroot)


if __name__ == "__main__":
    unittest.main()
