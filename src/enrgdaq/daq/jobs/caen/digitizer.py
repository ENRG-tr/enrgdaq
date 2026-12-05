# pyright: reportPrivateImportUsage=false
import ctypes as ct
import io
import os
import queue
import subprocess
import sys
import threading
import time
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import Any, Literal, Optional

import numpy as np
import pyarrow as pa

try:
    from caen_libs import caendigitizer as dgtz
except Exception:
    from enum import Enum
    from types import SimpleNamespace

    # Create proper Enum fallbacks for schema generation
    class TriggerMode(int, Enum):
        DISABLED = 0
        ACQ_ONLY = 1
        EXTOUT_ONLY = 2
        ACQ_AND_EXTOUT = 3

    class AcqMode(int, Enum):
        SW_CONTROLLED = 0

    class TriggerPolarity(int, Enum):
        ON_RISING_EDGE = 0
        ON_FALLING_EDGE = 1

    class IOLevel(str, Enum):
        NIM = "NIM"
        TTL = "TTL"

    dgtz = SimpleNamespace()
    dgtz.TriggerMode = TriggerMode
    dgtz.AcqMode = AcqMode
    dgtz.TriggerPolarity = TriggerPolarity
    dgtz.IOLevel = IOLevel
    dgtz.ConnectionType = {}
    dgtz.Device = None
    dgtz.BoardInfo = None
import lz4.frame
import msgspec
from msgspec import Struct

from enrgdaq.daq.base import DAQJob
from enrgdaq.daq.models import (
    DAQJobConfig,
    DAQJobMessage,
    DAQJobMessageStop,
    LogVerbosity,
)
from enrgdaq.daq.store.models import (
    DAQJobMessageStorePyArrow,
    DAQJobStoreConfig,
    DAQJobStoreConfigPyROOT,
)
from enrgdaq.daq.jobs.caen.digitizer_raw import (
    RAW_FORMAT_DESCRIPTION,
    NOMINAL_V1751_SAMPLING_RATE_HZ,
    RAW_FORMAT_VERSION,
    RAW_MAX_SAMPLES_PER_CHANNEL,
    RAW_TTT_BITS,
    RAW_TTT_PERIOD_NS,
    RAW_WAVEFORM_CALLBACK,
    RawAcquisitionArgs as RawCAENAcquisitionArgs,
    RawAcquisitionStats,
    build_run_info_table,
    build_run_summary_table,
    empty_events_table,
    resolve_raw_file_path,
    table_from_native_batch,
)
from enrgdaq.utils.time import get_now_unix_timestamp_ms

DAQ_JOB_CAEN_DIGITIZER_SEND_EVERY_MB = 1
UINT16_SIZE = ct.sizeof(ct.c_uint16)
RAW_PUBLISH_DRAIN_TIMEOUT_SECONDS = 10.0
RAW_REQUIRED_BOARD_MODELS = frozenset({"V1751", "VX1751"})
RAW_REQUIRED_ADC_BITS = 10
RAW_REQUIRED_CHANNELS = 8


class BaselinePosition(str, Enum):
    """Position of the baseline in the ADC range."""

    TOP = "TOP"  # Baseline at 1023 (max) - signals go negative
    MIDDLE = "MIDDLE"  # Baseline at 512 (center) - signals go both ways
    BOTTOM = "BOTTOM"  # Baseline at 0 (min) - signals go positive

    def get_target_value(self) -> int:
        """Get the target ADC value for this baseline position."""
        if self == BaselinePosition.TOP:
            return 1023
        elif self == BaselinePosition.MIDDLE:
            return 512
        else:  # BOTTOM
            return 0


class DAQJobCAENDigitizerConfig(DAQJobConfig):
    """
    Configuration class for the CAEN Digitizer DAQ Job.
    """

    connection_type: Literal[
        "USB", "PCI_EXPRESS_A4818", "PCI_EXPRESS_A2818", "OPTICAL_LINK"
    ]
    link_number: str
    conet_node: int = 0
    vme_base_address: int = 0
    record_length: int = 1024
    channel_enable_mask: int = 1
    channel_self_trigger_threshold_mv: int = 100  # Threshold in mV from baseline
    channel_self_trigger_channel_mask: int = 0
    trigger_polarity: dgtz.TriggerPolarity = dgtz.TriggerPolarity.ON_RISING_EDGE
    channel_dc_offsets: dict[int, int] = {}
    sw_trigger_mode: dgtz.TriggerMode = dgtz.TriggerMode.DISABLED
    ext_trigger_mode: dgtz.TriggerMode = dgtz.TriggerMode.DISABLED
    max_num_events_blt: int = 1
    acquisition_mode: dgtz.AcqMode = dgtz.AcqMode.SW_CONTROLLED
    filter_threshold_mv: int = 50  # Keep samples deviating more than this from baseline
    event_filter_out_peak_threshold: int = (
        0  # Drop events whose peak deviation is below this (mV); 0 disables
    )
    io_level: dgtz.IOLevel = dgtz.IOLevel.NIM
    post_trigger_size: int = 80

    waveform_store_config: Optional[DAQJobStoreConfig] = None
    stats_store_config: Optional[DAQJobStoreConfig] = None

    run_number: int | None = None
    """Run number. Required when waveform_store_config.pyroot is used."""
    run_type: str = "physics"
    run_note: str | None = None
    operator: str | None = None

    baseline_position: BaselinePosition = BaselinePosition.TOP

    save_npy_lz4: bool = False
    output_filename: str | None = None

    restart_driver_command: str | None = None
    """
    Command to restart the driver. If provided, the driver will be restarted
    after the DAQ job is stopped.
    """

    sw_trigger_interval_ms: int | None = None
    """Auto SW trigger interval in ms. None or <=0 disables."""


DIGITIZER_C_DLL_PATH = "./src/enrgdaq/daq/jobs/caen/digitizer/libdigitizer.so"


WAVEFORM_CALLBACK_FUNC = ct.CFUNCTYPE(None, ct.c_void_p)
STATS_CALLBACK_FUNC = ct.CFUNCTYPE(None, ct.c_void_p)


class RunAcquisitionArgs(ct.Structure):
    _fields_ = [
        ("handle", ct.c_int),
        ("is_debug_verbosity", ct.c_int),
        ("filter_threshold", ct.c_int),
        ("calibration_target_baseline", ct.c_int),
        ("waveform_callback", WAVEFORM_CALLBACK_FUNC),
        ("stats_callback", STATS_CALLBACK_FUNC),
        ("channel_dc_offsets", ct.c_void_p),
        ("event_filter_out_peak_threshold", ct.c_int),
    ]


class WaveformSamplesRaw(ct.Structure):
    _fields_ = [
        ("len", ct.c_uint32),
        # ("pc_unix_ms_timestamp", ct.POINTER(ct.c_uint64)),
        ("real_ns_timestamp", ct.POINTER(ct.c_uint64)),
        ("event_counter", ct.POINTER(ct.c_uint32)),
        # ("trigger_time_tag", ct.POINTER(ct.c_uint32)),
        ("channel", ct.POINTER(ct.c_uint8)),
        ("sample_index", ct.POINTER(ct.c_uint32)),
        ("value_adc", ct.POINTER(ct.c_uint16)),
        ("value_mv", ct.POINTER(ct.c_int16)),
    ]


class AcquisitionStatsRaw(ct.Structure):
    _fields_ = [
        # Basic counts (acq_events/acq_samples count events passing the peak cut)
        ("acq_events", ct.c_long),
        ("acq_samples", ct.c_long),
        ("raw_events", ct.c_long),
        # Value statistics (in mV)
        ("sum_value_mv", ct.c_long),
        ("sum_value_mv_squared", ct.c_long),
        ("min_value_mv", ct.c_int16),
        ("max_value_mv", ct.c_int16),
        # Raw value statistics (adc*1000/1024)
        ("sum_raw_value_mv", ct.c_long),
        ("min_raw_value_mv", ct.c_int16),
        ("max_raw_value_mv", ct.c_int16),
        # Filter statistics
        ("samples_filtered_out", ct.c_long),
        ("total_samples_raw", ct.c_long),
        # Performance statistics
        ("events_dropped", ct.c_long),
        ("queue_depth", ct.c_long),
        ("processing_time_us", ct.c_long),
        ("buffer_flush_count", ct.c_long),
        ("events_filtered_out", ct.c_long),
    ]


class AcquisitionStats(Struct):
    # Basic counts (acq_events/acq_samples count events passing the peak cut)
    acq_events: int
    acq_samples: int
    raw_events: int
    # Value statistics (in mV)
    mean_value_mv: float  # Computed from sum_value_mv / acq_samples
    sum_value_mv_squared: int
    min_value_mv: int
    max_value_mv: int
    # Raw value statistics (adc*1000/1024)
    mean_raw_value_mv: float
    min_raw_value_mv: int
    max_raw_value_mv: int
    # Filter statistics
    samples_filtered_out: int
    total_samples_raw: int
    # Performance statistics
    events_dropped: int
    queue_depth: int
    processing_time_us: int
    buffer_flush_count: int
    # Event-level peak filter statistics
    events_filtered_out: int

    @classmethod
    def from_raw(cls, raw: AcquisitionStatsRaw):
        mean_value_mv = 0.0
        mean_raw_value_mv = 0.0
        if raw.acq_samples > 0:
            mean_value_mv = raw.sum_value_mv / raw.acq_samples
        if raw.total_samples_raw > 0:
            mean_raw_value_mv = raw.sum_raw_value_mv / raw.total_samples_raw

        return cls(
            acq_events=raw.acq_events,
            acq_samples=raw.acq_samples,
            raw_events=raw.raw_events,
            mean_value_mv=mean_value_mv,
            sum_value_mv_squared=raw.sum_value_mv_squared,
            min_value_mv=raw.min_value_mv,
            max_value_mv=raw.max_value_mv,
            mean_raw_value_mv=mean_raw_value_mv,
            min_raw_value_mv=raw.min_raw_value_mv,
            max_raw_value_mv=raw.max_raw_value_mv,
            samples_filtered_out=raw.samples_filtered_out,
            total_samples_raw=raw.total_samples_raw,
            events_dropped=raw.events_dropped,
            queue_depth=raw.queue_depth,
            processing_time_us=raw.processing_time_us,
            buffer_flush_count=raw.buffer_flush_count,
            events_filtered_out=raw.events_filtered_out,
        )


class DAQJobCAENDigitizer(DAQJob):
    """
    DAQJob for CAEN Digitizers using high-performance C library.
    """

    config_type = DAQJobCAENDigitizerConfig
    config: DAQJobCAENDigitizerConfig
    board_info: Optional[dgtz.BoardInfo] = None
    restart_offset = timedelta(seconds=5)

    _msg_buffer: bytearray
    _device: Optional[dgtz.Device] = None

    def __init__(self, config: DAQJobCAENDigitizerConfig, **kwargs):
        # Raw/lifecycle state must exist before super().__init__(), because the
        # base class starts the consume/publish threads before returning and a
        # stop message can arrive immediately.
        self._raw_active = False
        self._raw_root_template: DAQJobStoreConfigPyROOT | None = None
        self._raw_target_local_supervisor = False
        self._raw_config_warnings: list[str] = []
        self._raw_stop_event = threading.Event()
        self._raw_stop_reason: str | None = None
        self._raw_c_active = False
        self._raw_c_returned = False
        self._raw_c_return_code: int | None = None
        self._raw_callback_error = False
        self._raw_run_error = False
        self._raw_stats: RawAcquisitionStats | None = None
        self._raw_events_emitted = 0
        self._raw_samples_emitted = 0
        self._raw_started_utc_ns: int | None = None
        self._raw_ended_utc_ns: int | None = None
        self._raw_run_info_sent = False
        self._raw_empty_events_sent = False
        self._raw_summary_sent = False
        self._raw_lib_available = False
        self._raw_publisher_drained = False
        self._lib = None
        self._device = None
        self._writer_queue = None
        self._writer_thread = None
        self._sw_trigger_thread = None
        self._sw_trigger_stop_event = threading.Event()

        raw_store = (
            config.waveform_store_config.pyroot
            if config.waveform_store_config
            else None
        )
        if raw_store is not None:
            self._raw_active = True
            self._prepare_raw_config(config, raw_store)

        super().__init__(config, **kwargs)
        self._msg_buffer = bytearray()
        self._msg_buffer_lock = threading.Lock()

        if self.config.save_npy_lz4:
            assert self.config.output_filename is not None, (
                "output_filename is required when save_npy_lz4 is True"
            )
            os.makedirs(os.path.dirname(self.config.output_filename), exist_ok=True)
            self._writer_queue = queue.Queue()
            self._writer_thread = threading.Thread(
                target=self._writer_thread_func, daemon=True
            )

        self.ctr = 0

        for warning in self._raw_config_warnings:
            self._logger.warning(warning)

        # Rebuild so ctypes and C use the same ABI.
        self._logger.info("Compiling C library...")
        build = subprocess.run(
            ["make", "-C", os.path.dirname(DIGITIZER_C_DLL_PATH)],
            capture_output=True,
            text=True,
        )
        if build.returncode:
            raise RuntimeError(
                f"Failed to build CAEN digitizer library: {build.stderr}"
            )

        if self.config.restart_driver_command is not None:
            self._logger.info("Restarting driver...")
            ret = subprocess.run(
                self.config.restart_driver_command,
                shell=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            if ret.returncode != 0:
                self._logger.error(
                    f"Failed to restart driver with error code: {ret.returncode}"
                )
                self._logger.error(f"stdout: {ret.stdout}")
                self._logger.error(f"stderr: {ret.stderr}")

        self._lib = ct.CDLL(DIGITIZER_C_DLL_PATH)
        self._lib.run_acquisition.argtypes = [ct.c_void_p]
        self._lib.stop_acquisition.argtypes = []

        self._raw_lib_available = all(
            hasattr(self._lib, symbol)
            for symbol in (
                "prepare_raw_acquisition",
                "run_raw_acquisition",
                "stop_raw_acquisition",
            )
        )
        if self._raw_lib_available:
            self._lib.prepare_raw_acquisition.argtypes = []
            self._lib.prepare_raw_acquisition.restype = None
            self._lib.run_raw_acquisition.argtypes = [
                ct.POINTER(RawCAENAcquisitionArgs)
            ]
            self._lib.run_raw_acquisition.restype = ct.c_int
            self._lib.stop_raw_acquisition.argtypes = []
            self._lib.stop_raw_acquisition.restype = None
        elif self._raw_active:
            raise RuntimeError(
                f"Raw CAEN recorder requested but {DIGITIZER_C_DLL_PATH} does not "
                "export prepare_raw_acquisition/run_raw_acquisition/"
                "stop_raw_acquisition; rebuild the C library"
            )

        self._waveform_callback_delegate = WAVEFORM_CALLBACK_FUNC(
            self._waveform_callback
        )
        self._stats_callback_delegate = STATS_CALLBACK_FUNC(self._stats_callback)
        self._raw_callback_delegate = RAW_WAVEFORM_CALLBACK(self._raw_waveform_callback)
        self._converting_npy_lz4 = False

    def start(self):
        if self._raw_active:
            self._start_raw()
            return

        if self._writer_thread:
            self._writer_thread.start()

        try:
            self._logger.info("Opening Digitizer...")
            with dgtz.Device.open(
                dgtz.ConnectionType[self.config.connection_type],
                self.config.link_number,
                self.config.conet_node,
                self.config.vme_base_address,
            ) as device:
                self._device = device
                self._logger.info("Connected to Digitizer")
                self._run_acquisition(device)
        except Exception as e:
            self._logger.error(f"Error during acquisition: {e}", exc_info=True)

    def _start_raw(self):
        """Run the raw path and keep the device open until C returns."""
        try:
            self._logger.info("Opening Digitizer for raw acquisition...")
            with dgtz.Device.open(
                dgtz.ConnectionType[self.config.connection_type],
                self.config.link_number,
                self.config.conet_node,
                self.config.vme_base_address,
            ) as device:
                self._device = device
                self._logger.info("Connected to Digitizer")
                self._run_acquisition(device)
        except Exception as e:
            self._raw_run_error = True
            self._logger.error(f"Error during raw acquisition: {e}", exc_info=True)
        finally:
            # The raw C call is the only writer of the batch buffers.  Keep the
            # software device open until it has returned (the with block above
            # closes it), then publish the final metadata and stop the publisher
            # while the base object is still alive.
            self._raw_ended_utc_ns = self._raw_ended_utc_ns or time.time_ns()
            self._finalize_raw_output()
            self._drain_raw_publisher()
            self.free()

    def handle_message(self, message: DAQJobMessage) -> bool:
        if isinstance(message, DAQJobMessageStop) and self._raw_active:
            # Do not call the base implementation: for raw runs it sets
            # _has_been_freed and raises immediately, before the C recorder has
            # stopped and before the final summary can be delivered.
            self._request_raw_stop(message.reason)
            return True
        if not super().handle_message(message):
            return False
        if not isinstance(message, DAQJobMessageStop):
            return True
        if not self.config.save_npy_lz4 or self._converting_npy_lz4:
            return True

        self._converting_npy_lz4 = True
        # Convert npy.lz4 to root
        assert self.config.output_filename is not None

        npy_path = Path(self.config.output_filename)
        if not npy_path.exists():
            self._logger.warning(
                f"Npy file does not exist: {npy_path}, skipping conversion"
            )
            return True

        root_path = npy_path.parent / (npy_path.stem + ".root")
        self._logger.info(f"Running npy2root: {npy_path} -> {root_path}")
        subprocess.run(
            [
                sys.executable,
                "-m",
                "enrgdaq.tools.npy2root",
                str(npy_path),
                str(root_path),
            ],
            check=True,
        )

        return True

    def _run_acquisition(self, device: dgtz.Device):
        sw_thread = None
        try:
            self.board_info = device.get_info()
            if self._raw_active:
                self._validate_raw_board_identity(self.board_info)
            self._configure_device(device, self.board_info)

            if self._raw_active:
                self._run_raw_acquisition(device)
                return

            args = RunAcquisitionArgs()
            args.handle = device.handle
            args.is_debug_verbosity = self.config.verbosity == LogVerbosity.DEBUG
            args.filter_threshold = self.config.filter_threshold_mv
            args.event_filter_out_peak_threshold = (
                self.config.event_filter_out_peak_threshold
            )
            args.calibration_target_baseline = (
                self.config.baseline_position.get_target_value()
            )
            args.waveform_callback = self._waveform_callback_delegate
            args.stats_callback = self._stats_callback_delegate

            sw_thread = self._start_sw_trigger(device)
            self._lib.run_acquisition(ct.pointer(args))
        except Exception as e:
            self._logger.error(
                f"Error during C-based acquisition setup: {e}", exc_info=True
            )
            if self._raw_active:
                self._raw_run_error = True
                raise
        finally:
            if sw_thread is not None:
                self._sw_trigger_stop_event.set()
                sw_thread.join(timeout=1.0)
                self._sw_trigger_thread = None

    def _start_sw_trigger(self, device: dgtz.Device) -> threading.Thread | None:
        interval = self.config.sw_trigger_interval_ms
        if interval is None or interval <= 0:
            return None
        if self.config.sw_trigger_mode == dgtz.TriggerMode.DISABLED:
            self._logger.warning(
                "sw_trigger_interval_ms set but sw_trigger_mode is DISABLED"
            )
        self._sw_trigger_stop_event.clear()
        thread = threading.Thread(
            target=self._sw_trigger_loop, args=(device, interval), daemon=True
        )
        self._sw_trigger_thread = thread
        thread.start()
        self._logger.info(f"Auto SW trigger every {interval} ms")
        return thread

    def _run_raw_acquisition(self, device: dgtz.Device):
        self._validate_raw_board_settings(device)
        self._raw_started_utc_ns = time.time_ns()

        # The metadata row must be queued before the first event batch so the
        # events tree is created in the same run-scoped file with its schema
        # and file metadata already defined.
        run_info = self._collect_raw_run_info(device)
        run_info_table = build_run_info_table(run_info)
        if run_info_table.num_rows != 1:
            raise RuntimeError("runInfo table must contain exactly one row")
        self._send_raw_table(
            run_info_table,
            "runInfo",
            text_objects={
                "daqConfig": self.info.config,
                "formatDescription": RAW_FORMAT_DESCRIPTION,
            },
        )
        self._raw_run_info_sent = True

        self._lib.prepare_raw_acquisition()
        stats = RawAcquisitionStats()
        self._raw_stats = stats
        args = RawCAENAcquisitionArgs()
        args.handle = int(device.handle)
        args.waveform_callback = self._raw_callback_delegate
        args.stats = ct.pointer(stats)

        sw_thread = None
        return_code = 0
        try:
            self._raw_c_active = True
            if self._raw_stop_event.is_set():
                return_code = 0
            else:
                sw_thread = self._start_sw_trigger(device)
                return_code = self._lib.run_raw_acquisition(ct.byref(args))
        finally:
            self._raw_c_active = False
            self._raw_c_returned = True
            self._raw_c_return_code = return_code
            self._raw_ended_utc_ns = time.time_ns()
            if sw_thread is not None:
                self._sw_trigger_stop_event.set()
                sw_thread.join(timeout=1.0)
                self._sw_trigger_thread = None

    def _raw_waveform_callback(self, batch_ptr: ct.c_void_p) -> int:
        """Copy a C-owned batch into Arrow and enqueue it.

        Returns 0 on success and nonzero on any failure.  The copy is complete
        before this callback returns, so the C recorder may reuse its buffer.
        """
        if self._raw_callback_error:
            return 1
        try:
            table, event_count, sample_count = table_from_native_batch(batch_ptr)
            if event_count == 0:
                return 0
            self._send_raw_table(table, "events")
            self._raw_events_emitted += event_count
            self._raw_samples_emitted += sample_count
            return 0
        except BaseException as e:
            self._raw_callback_error = True
            self._logger.error(f"Raw waveform callback failed: {e}", exc_info=True)
            return 1

    def _sw_trigger_loop(self, device: dgtz.Device, interval_ms: int):
        interval_s = interval_ms / 1000.0
        while not self._sw_trigger_stop_event.wait(interval_s):
            if self._has_been_freed or self._raw_stop_event.is_set():
                break
            try:
                device.send_sw_trigger()
            except Exception as e:
                self._logger.warning(f"SW trigger failed: {e}")

    def _configure_device(self, device: dgtz.Device, info: dgtz.BoardInfo):
        """
        Configures the digitizer based on the job configuration.
        """
        device.reset()
        device.set_record_length(self.config.record_length)
        device.set_channel_enable_mask(self.config.channel_enable_mask)

        trigger_threshold_lsb = self._trigger_threshold_lsb()

        for channel in range(info.channels):
            device.set_channel_trigger_threshold(
                channel,
                trigger_threshold_lsb,
            )
            device.set_trigger_polarity(
                channel,
                self.config.trigger_polarity,
            )
            device.set_channel_self_trigger(
                dgtz.TriggerMode.ACQ_ONLY
                if (self.config.channel_self_trigger_channel_mask & (1 << channel))
                else dgtz.TriggerMode.DISABLED,
                (1 << channel),
            )
            if channel in self.config.channel_dc_offsets:
                device.set_channel_dc_offset(
                    channel, self.config.channel_dc_offsets[channel]
                )
        device.set_sw_trigger_mode(self.config.sw_trigger_mode)
        device.set_ext_trigger_input_mode(self.config.ext_trigger_mode)
        device.set_max_num_events_blt(self.config.max_num_events_blt)
        device.set_acquisition_mode(self.config.acquisition_mode)
        device.set_io_level(self.config.io_level)
        device.set_post_trigger_size(self.config.post_trigger_size)
        device.calibrate()

    def _trigger_threshold_lsb(self) -> int:
        target_baseline = self.config.baseline_position.get_target_value()
        delta = self.config.channel_self_trigger_threshold_mv * 1024 // 1000
        if self.config.trigger_polarity == dgtz.TriggerPolarity.ON_RISING_EDGE:
            threshold = target_baseline + delta
        else:
            threshold = target_baseline - delta
        # Preserve the legacy clamp (10-bit ADC: 0-1023; 1024 is the old
        # inclusive upper bound and is intentionally kept unchanged).
        return max(0, min(1024, threshold))

    def _prepare_raw_config(
        self, config: DAQJobCAENDigitizerConfig, raw_store: DAQJobStoreConfigPyROOT
    ) -> None:
        if config.run_number is None:
            raise ValueError("run_number is required for raw PyROOT recording")
        store_config = config.waveform_store_config
        assert store_config is not None
        if (
            config.save_npy_lz4
            or config.output_filename
            or store_config.store_types != {DAQJobStoreConfigPyROOT}
        ):
            raise ValueError(
                "Raw PyROOT recording cannot be mixed with legacy waveform outputs"
            )
        if not 0 < config.record_length <= RAW_MAX_SAMPLES_PER_CHANNEL:
            raise ValueError(
                f"Raw record_length must be 1 through {RAW_MAX_SAMPLES_PER_CHANNEL}"
            )
        self._raw_root_template = msgspec.structs.replace(
            raw_store,
            file_path=resolve_raw_file_path(
                raw_store.file_path, config.run_number, raw_store.add_date
            ),
            add_date=False,
            text_objects={},
            expected_entries={},
            close_file=False,
        )
        self._raw_target_local_supervisor = store_config.target_local_supervisor
        if raw_store.tree_name != "events":
            self._raw_config_warnings.append("Raw PyROOT always uses the 'events' tree")
        if config.stats_store_config is not None:
            self._raw_config_warnings.append(
                "Raw PyROOT reports counts in runSummary instead of legacy stats"
            )

    def _raw_replace_root(self, **updates: Any) -> DAQJobStoreConfigPyROOT:
        assert self._raw_root_template is not None
        return msgspec.structs.replace(self._raw_root_template, **updates)

    def _send_raw_table(self, table: pa.Table, tree_name: str, **updates: Any):
        self._put_message_out(
            DAQJobMessageStorePyArrow(
                store_config=DAQJobStoreConfig(
                    pyroot=self._raw_replace_root(tree_name=tree_name, **updates),
                    target_local_supervisor=self._raw_target_local_supervisor,
                ),
                table=table,
            ),
            use_shm=False,
        )

    @staticmethod
    def _enum_name(value: Any) -> str:
        return getattr(value, "name", str(value))

    @staticmethod
    def _safe_getter(obj: Any, getter: str, *args: Any) -> tuple[bool, Any]:
        try:
            return True, getattr(obj, getter)(*args)
        except Exception:
            return False, None

    def _validate_raw_board_identity(self, info: Any) -> None:
        model_name = str(getattr(info, "model_name", "")).strip("\x00 ")
        if model_name.upper() not in RAW_REQUIRED_BOARD_MODELS:
            raise RuntimeError(
                f"raw recorder requires a V1751/VX1751 board, got {model_name!r}"
            )
        if int(getattr(info, "channels", -1)) != RAW_REQUIRED_CHANNELS:
            raise RuntimeError(
                f"raw recorder requires {RAW_REQUIRED_CHANNELS} channels, "
                f"board reports {getattr(info, 'channels', None)!r}"
            )
        if int(getattr(info, "adc_n_bits", -1)) != RAW_REQUIRED_ADC_BITS:
            raise RuntimeError(
                f"raw recorder requires a {RAW_REQUIRED_ADC_BITS}-bit ADC, "
                f"board reports {getattr(info, 'adc_n_bits', None)!r}"
            )
        firmware = getattr(info, "firmware_code", None)
        if firmware is None or int(firmware) != 0:
            raise RuntimeError(
                "raw recorder requires standard (non-DPP) V1751/VX1751 firmware, "
                f"board reports {self._enum_name(firmware)!r}"
            )

    def _validate_raw_board_settings(self, device: dgtz.Device) -> None:
        ok, des_mode = self._safe_getter(device, "get_des_mode")
        if not ok:
            raise RuntimeError("raw recorder requires the DES mode readback")
        if int(des_mode) != 0:
            raise RuntimeError(
                "raw recorder requires non-DES 1 GS/s mode, "
                f"board reports DES mode {des_mode!r}"
            )

    def _collect_raw_run_info(self, device: dgtz.Device) -> dict[str, Any]:
        info = self.board_info
        if info is None:
            raise RuntimeError("board info is not available for runInfo")
        channels = int(getattr(info, "channels", RAW_REQUIRED_CHANNELS))
        threshold = self._trigger_threshold_lsb()
        values: dict[str, Any] = {
            "formatVersion": RAW_FORMAT_VERSION,
            "runNumber": int(self.config.run_number),
            "runType": str(self.config.run_type),
            "startTimeUnixNs": int(self._raw_started_utc_ns or time.time_ns()),
            "daqName": "ENRGDAQ",
            "recordLengthSet": int(self.config.record_length),
            "postTriggerPercentSet": int(self.config.post_trigger_size),
            "samplingRateMHz": NOMINAL_V1751_SAMPLING_RATE_HZ // 1_000_000,
            "adcBits": int(getattr(info, "adc_n_bits", 0)),
            "timeTagLsbNs": float(RAW_TTT_PERIOD_NS),
            "timeTagBits": RAW_TTT_BITS,
            "selfTriggerChannelMask": int(
                self.config.channel_self_trigger_channel_mask
            ),
            "triggerPolarity": self._enum_name(self.config.trigger_polarity).lower(),
            "filterEnabled": False,
            "daqMaxSamplesPerChannel": RAW_MAX_SAMPLES_PER_CHANNEL,
            "boardModel": str(getattr(info, "model_name", "")).strip("\x00 "),
            "boardSerial": str(getattr(info, "serial_number", "")),
            "firmwareRoc": str(getattr(info, "roc_firmware_rel", "")),
            "firmwareAmc": str(getattr(info, "amc_firmware_rel", "")),
            "channelId": list(range(channels)),
            "triggerHeightMvSet": [float(self.config.channel_self_trigger_threshold_mv)]
            * channels,
            "triggerThresholdAdcSet": [threshold] * channels,
        }
        if self.config.run_note is not None:
            values["runNote"] = self.config.run_note
        if self.config.operator is not None:
            values["operatorName"] = self.config.operator
        sources = [
            name
            for name, enabled in (
                ("software", int(self.config.sw_trigger_mode) & 1),
                ("external", int(self.config.ext_trigger_mode) & 1),
                ("self", self.config.channel_self_trigger_channel_mask),
            )
            if enabled
        ]
        values["triggerSource"] = ", ".join(sources) or "none configured"
        try:
            source_dir = Path(__file__).resolve().parents[5]
            if (source_dir / ".git").exists():
                version = subprocess.check_output(
                    [
                        "git",
                        "-C",
                        str(source_dir),
                        "describe",
                        "--always",
                        "--dirty",
                        "--abbrev=40",
                    ],
                    text=True,
                    stderr=subprocess.DEVNULL,
                    timeout=2,
                ).strip()
                if version:
                    values["daqCommit"] = version
        except (OSError, subprocess.SubprocessError):
            self._logger.warning("No DAQ source revision available for runInfo")

        unavailable: list[str] = []
        for key, getter in (
            ("recordLengthReadback", "get_record_length"),
            ("postTriggerPercentReadback", "get_post_trigger_size"),
            ("channelMask", "get_channel_enable_mask"),
        ):
            ok, value = self._safe_getter(device, getter)
            if ok:
                values[key] = int(value)
            else:
                unavailable.append(getter)
        if "channelMask" not in values:
            values["channelMask"] = int(self.config.channel_enable_mask)

        for key, getter in (
            ("dcOffsetDacReadback", "get_channel_dc_offset"),
            ("triggerThresholdAdcReadback", "get_channel_trigger_threshold"),
        ):
            readback: list[int] = []
            for channel in range(channels):
                ok, value = self._safe_getter(device, getter, channel)
                if not ok:
                    unavailable.append(f"{getter}[{channel}]")
                    break
                readback.append(int(value))
            else:
                values[key] = readback

        # Set values are only reported when every channel was explicitly set.
        if all(
            channel in self.config.channel_dc_offsets for channel in range(channels)
        ):
            values["dcOffsetDacSet"] = [
                int(self.config.channel_dc_offsets[channel])
                for channel in range(channels)
            ]
        ok, polarity = self._safe_getter(device, "get_trigger_polarity", 0)
        if ok:
            values["triggerPolarity"] = self._enum_name(polarity).lower()

        values["unavailableReadbacks"] = sorted(unavailable)
        if unavailable:
            self._logger.warning(
                "Raw runInfo omits unavailable readbacks: "
                + ", ".join(sorted(unavailable))
            )
        return values

    def _request_raw_stop(self, reason: str) -> None:
        if self._raw_stop_reason is None:
            self._raw_stop_reason = str(reason)
        self._raw_stop_event.set()
        self._sw_trigger_stop_event.set()
        self._logger.info(f"Raw acquisition stop requested: {reason}")
        if self._raw_c_active and self._raw_lib_available and self._lib is not None:
            try:
                self._lib.stop_raw_acquisition()
            except Exception as e:
                self._logger.error(f"Failed to request raw C stop: {e}")

    def _finalize_raw_output(self) -> None:
        if not self._raw_active or self._raw_summary_sent:
            return
        if not self._raw_run_info_sent:
            self._logger.warning(
                "Raw run ended before runInfo was sent; no runSummary will be emitted"
            )
            return

        emitted_events = self._raw_events_emitted
        emitted_samples = self._raw_samples_emitted

        if emitted_events == 0 and not self._raw_empty_events_sent:
            try:
                self._send_raw_table(empty_events_table(), "events")
                self._raw_empty_events_sent = True
            except Exception as e:
                self._raw_run_error = True
                self._logger.error(f"Failed to send typed empty events tree: {e}")

        stats = self._raw_stats
        stats_valid = stats is not None and self._raw_c_returned
        events_read = int(stats.events_read) if stats_valid else 0
        samples_read = int(stats.samples_read) if stats_valid else 0
        events_dropped = int(stats.events_dropped) if stats_valid else 0
        samples_dropped = int(stats.samples_dropped) if stats_valid else 0
        expected_events = max(0, events_read - events_dropped)
        expected_samples = max(0, samples_read - samples_dropped)
        counts_match = (
            stats_valid
            and expected_events == emitted_events
            and expected_samples == emitted_samples
        )
        end_reason = "normal"
        if (
            not stats_valid
            or self._raw_run_error
            or self._raw_callback_error
            or self._raw_c_return_code not in (None, 0)
            or not counts_match
        ):
            end_reason = "error"

        if stats_valid and not counts_match:
            self._logger.error(
                "Raw emitted counts do not match C counters: "
                f"events {emitted_events} vs {expected_events}, "
                f"samples {emitted_samples} vs {expected_samples}"
            )
        summary: dict[str, Any] = {
            "stopTimeUnixNs": int(self._raw_ended_utc_ns or time.time_ns()),
            "nEventsRead": events_read,
            "nEventsWritten": emitted_events,
            "nEventsLostByCounter": int(stats.events_lost_by_counter)
            if stats_valid
            else 0,
            "nEventsDroppedByDaq": events_dropped,
            "nSamplesWritten": emitted_samples,
            "nSamplesDropped": samples_dropped,
            "nChannelRecordsTruncated": 0,
            "nChannelRecordsAtAdcLimit": int(stats.channel_records_at_adc_limit)
            if stats_valid
            else 0,
            "nReadoutErrors": int(stats.readout_errors) if stats_valid else 0,
            "endReason": end_reason,
        }
        try:
            self._send_raw_table(
                build_run_summary_table(summary),
                "runSummary",
                expected_entries={"runInfo": 1, "events": emitted_events},
                close_file=True,
            )
            self._raw_summary_sent = True
            self._logger.info(
                f"Raw run summary queued: endReason={end_reason}, "
                f"events={emitted_events}, samples={emitted_samples}, "
                f"readoutErrors={summary['nReadoutErrors']}"
            )
        except Exception as e:
            self._raw_run_error = True
            self._logger.error(f"Failed to queue raw runSummary: {e}", exc_info=True)

    def _drain_raw_publisher(self) -> None:
        if self._raw_publisher_drained:
            return
        self._raw_publisher_drained = True
        publish_thread = getattr(self, "_publish_thread", None)
        if publish_thread is None:
            return
        self._publish_buffer.put(None)
        publish_thread.join(timeout=RAW_PUBLISH_DRAIN_TIMEOUT_SECONDS)
        if publish_thread.is_alive():
            self._logger.error(
                "Raw publisher did not drain the final summary within "
                f"{RAW_PUBLISH_DRAIN_TIMEOUT_SECONDS:.1f}s"
            )

    def _waveform_callback(self, buffer_ptr: ct.c_void_p):
        assert (
            self.config.waveform_store_config is not None or self.config.save_npy_lz4
        ), "waveform_store_config is None and save_npy_lz4 is False"
        waveform_ptr = ct.cast(buffer_ptr, ct.POINTER(WaveformSamplesRaw)).contents

        keys_to_send = [
            field[0] for field in WaveformSamplesRaw._fields_ if field[0] != "len"
        ]
        data_columns = {}

        for field in keys_to_send:
            data_columns[field] = np.ctypeslib.as_array(
                getattr(waveform_ptr, field), shape=(waveform_ptr.len,)
            ).copy()

        if self.config.save_npy_lz4:
            assert self._writer_queue is not None

            if self._writer_queue.qsize() > 100:
                self._logger.warning(
                    f"Writer queue size high: {self._writer_queue.qsize()}"
                )

            self._writer_queue.put_nowait(data_columns)
            return

        assert self.config.waveform_store_config is not None

        # Create PyArrow table from numpy arrays
        table = pa.table(data_columns)

        self._put_message_out(
            DAQJobMessageStorePyArrow(
                store_config=self.config.waveform_store_config,
                table=table,
            ),
            use_shm=False,
        )

    def _writer_thread_func(self):
        assert (
            self.config.output_filename is not None and self._writer_queue is not None
        )

        while not self._has_been_freed:
            try:
                data = self._writer_queue.get()
                if data is None:
                    self._writer_queue.task_done()
                    break

                start_time = time.time()
                self._save_waveform_to_npy_lz4(data, self.config.output_filename)

                # Only log debug if it takes significant time to avoid log spam
                elapsed = time.time() - start_time
                if elapsed > 0.001:
                    self._logger.debug(
                        f"Took {elapsed:.6f} seconds to write to the npy.lz4 file"
                    )

                self._writer_queue.task_done()
            except Exception as e:
                self._logger.error(f"Error in writer thread: {e}", exc_info=True)

    def _stats_callback(self, buffer_ptr: ct.c_void_p):
        assert self.config.stats_store_config is not None, "stats_store_config is None"
        stats_raw = ct.cast(buffer_ptr, ct.POINTER(AcquisitionStatsRaw)).contents
        stats = AcquisitionStats.from_raw(stats_raw)

        # Create PyArrow table for stats
        table = pa.table(
            {
                "timestamp": [get_now_unix_timestamp_ms()],
                # Basic counts
                "acq_events": [stats.acq_events],
                "acq_samples": [stats.acq_samples],
                "raw_events": [stats.raw_events],
                # Value statistics (in mV)
                "mean_value_mv": [stats.mean_value_mv],
                "sum_value_mv_squared": [stats.sum_value_mv_squared],
                "min_value_mv": [stats.min_value_mv],
                "max_value_mv": [stats.max_value_mv],
                # Raw value statistics (adc*1000/1024)
                "mean_raw_value_mv": [stats.mean_raw_value_mv],
                "min_raw_value_mv": [stats.min_raw_value_mv],
                "max_raw_value_mv": [stats.max_raw_value_mv],
                # Filter statistics
                "samples_filtered_out": [stats.samples_filtered_out],
                "total_samples_raw": [stats.total_samples_raw],
                # Performance statistics
                "events_dropped": [stats.events_dropped],
                "queue_depth": [stats.queue_depth],
                "processing_time_us": [stats.processing_time_us],
                "buffer_flush_count": [stats.buffer_flush_count],
                "events_filtered_out": [stats.events_filtered_out],
            }
        )

        self._put_message_out(
            DAQJobMessageStorePyArrow(
                store_config=self.config.stats_store_config,
                table=table,
            )
        )

    def _stop_acquisition(self):
        if self._raw_active:
            # The raw start thread owns the device and calls stop_raw_acquisition
            # while C is active.  Never close the device from this (consume /
            # destructor) thread while the C recorder may still be using it.
            if self._sw_trigger_thread is not None:
                self._sw_trigger_stop_event.set()
                self._sw_trigger_thread.join(timeout=1.0)
                self._sw_trigger_thread = None
            if (
                self._raw_c_active
                and not self._raw_c_returned
                and self._raw_lib_available
                and self._lib is not None
            ):
                try:
                    self._lib.stop_raw_acquisition()
                except Exception:
                    pass
            return
        # stop auto trigger thread if running
        if self._sw_trigger_thread is not None:
            self._sw_trigger_stop_event.set()
            self._sw_trigger_thread.join(timeout=1.0)
            self._sw_trigger_thread = None
        if self._writer_thread and self._writer_queue:
            self._logger.info("Stopping writer thread...")
            self._writer_queue.put(None)
            self._writer_thread.join()
        self._logger.info("Stopping acquisition...")
        if self._lib:
            self._lib.stop_acquisition()
        if self._device:
            self._logger.info("Closing Digitizer...")
            self._device.close()

    def __del__(self):
        if not hasattr(self, "_logger"):
            return
        self._stop_acquisition()
        return super().__del__()

    def _save_waveform_to_npy_lz4(self, data_columns: dict, path: str):
        """
        Saves waveform data by appending to a lz4 compressed npy file.
        """
        # Save the numpy array to a in-memory buffer
        with io.BytesIO() as bio:
            np.save(bio, data_columns)
            frame = bio.getvalue()

        # Compress the frame
        compressed = lz4.frame.compress(frame, compression_level=-1)

        # Append the compressed frame to the file
        with open(path, "ab") as f:
            # Write the size of the compressed frame first
            f.write(len(compressed).to_bytes(4, "little"))
            # Write the compressed frame
            f.write(compressed)
