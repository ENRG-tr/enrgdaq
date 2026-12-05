"""Native CAEN raw-batch ABI and Arrow schemas; no hardware or ROOT imports."""

from __future__ import annotations

import ctypes as ct
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

import numpy as np
import pyarrow as pa

from enrgdaq.utils.file import modify_file_path

CHANNEL_COUNT = 8
RAW_ADC_BITS = 10
RAW_TTT_PERIOD_NS = 8

# The standard V1751/VX1751 waveform firmware samples at 1 GS/s.  This is a
# property of the validated board model, not a value read back from hardware.
NOMINAL_V1751_SAMPLING_RATE_HZ = 1_000_000_000
RAW_MAX_SAMPLES_PER_CHANNEL = 131072
RAW_TTT_BITS = 31

RAW_FORMAT_VERSION = 1


class RawEventHeader(ct.Structure):
    """ctypes mirror of ``RawEventHeader_t`` in raw_recorder.h."""

    _fields_ = [
        ("event_counter", ct.c_uint32),
        ("trigger_time_tag", ct.c_uint32),
        ("trigger_time_ns", ct.c_uint64),
        ("pc_time_ns", ct.c_uint64),
        ("board_id", ct.c_uint32),
        ("pattern", ct.c_uint32),
        ("channel_mask", ct.c_uint32),
        ("channel_n_samples", ct.c_uint32 * CHANNEL_COUNT),
    ]


class RawWaveformBatch(ct.Structure):
    """ctypes mirror of ``RawWaveformBatch_t`` in raw_recorder.h."""

    _fields_ = [
        ("event_count", ct.c_uint32),
        ("sample_count", ct.c_uint32),
        ("events", ct.POINTER(RawEventHeader)),
        ("samples", ct.POINTER(ct.c_uint16)),
    ]


class RawAcquisitionStats(ct.Structure):
    """ctypes mirror of ``RawAcquisitionStats_t`` in raw_recorder.h."""

    _fields_ = [
        ("events_read", ct.c_uint64),
        ("events_lost_by_counter", ct.c_uint64),
        ("events_dropped", ct.c_uint64),
        ("samples_read", ct.c_uint64),
        ("samples_dropped", ct.c_uint64),
        ("channel_records_at_adc_limit", ct.c_uint64),
        ("readout_errors", ct.c_uint64),
    ]


RAW_WAVEFORM_CALLBACK = ct.CFUNCTYPE(ct.c_int, ct.c_void_p)


class RawAcquisitionArgs(ct.Structure):
    """ctypes mirror of ``RawAcquisitionArgs_t`` in raw_recorder.h."""

    _fields_ = [
        ("handle", ct.c_int),
        ("waveform_callback", RAW_WAVEFORM_CALLBACK),
        ("stats", ct.POINTER(RawAcquisitionStats)),
    ]


RAW_EVENT_SCHEMA = pa.schema(
    [
        pa.field("eventCounter", pa.uint32(), nullable=False),
        pa.field("triggerTimeTag", pa.uint32(), nullable=False),
        pa.field("boardId", pa.uint32(), nullable=False),
        pa.field("pattern", pa.uint32(), nullable=False),
        pa.field("channelMask", pa.uint32(), nullable=False),
        pa.field("nChannels", pa.uint32(), nullable=False),
        pa.field("triggerTimeNs", pa.uint64(), nullable=False),
        pa.field("pcTimeNs", pa.uint64(), nullable=False),
        pa.field("channelId", pa.list_(pa.uint8()), nullable=False),
        pa.field("channelNSamplesDigitizer", pa.list_(pa.uint32()), nullable=False),
        pa.field("channelNSamples", pa.list_(pa.uint32()), nullable=False),
        pa.field("sampleValueAdc", pa.list_(pa.uint16()), nullable=False),
    ]
)


RAW_FORMAT_DESCRIPTION = (
    "ENRGDAQ raw CAEN V1751/VX1751 waveform format v1. "
    "Each events entry has one trigger header and untouched uint16 ADC samples; "
    "channelId and channelNSamples describe consecutive segments of sampleValueAdc. "
    "channelNSamplesDigitizer is the delivered count per channel. "
    "triggerTimeTag preserves the whole hardware word. triggerTimeNs uses "
    "the low 31 bits (8 ns per tick, 16 ns resolution), with observed wraps "
    "unwrapped. It refers to the trigger, not sample zero. Sparse readout can "
    "miss wraps. pcTimeNs is host Unix time at block readout. "
    "No software cuts, baseline subtraction, or mV conversion are applied."
)


def _offsets(lengths: np.ndarray) -> pa.Array:
    offsets = np.zeros(len(lengths) + 1, dtype=np.int32)
    np.cumsum(lengths, out=offsets[1:])
    return pa.array(offsets)


def empty_events_table() -> pa.Table:
    return RAW_EVENT_SCHEMA.empty_table()


def table_from_native_batch(batch_ptr: int | ct.c_void_p) -> tuple[pa.Table, int, int]:
    """Copy the waveform and header buffers before C reuses them."""
    if not batch_ptr:
        raise ValueError("Missing raw waveform batch")
    batch = ct.cast(batch_ptr, ct.POINTER(RawWaveformBatch)).contents
    ne, ns = batch.event_count, batch.sample_count
    if ne == ns == 0:
        return empty_events_table(), 0, 0
    if not (0 < ne <= 32 and 0 < ns <= CHANNEL_COUNT * RAW_MAX_SAMPLES_PER_CHANNEL):
        raise ValueError(f"Invalid raw batch size: {ne} events, {ns} samples")
    if not batch.events or not batch.samples:
        raise ValueError("Missing raw batch buffers")

    header_bytes = ct.string_at(batch.events, ne * ct.sizeof(RawEventHeader))
    headers = np.frombuffer(header_bytes, dtype=np.dtype(RawEventHeader))
    counts = headers["channel_n_samples"]
    present = counts != 0
    per_event = counts.sum(axis=1, dtype=np.uint64)
    mask = present @ (1 << np.arange(CHANNEL_COUNT, dtype=np.uint32))
    if (
        int(per_event.sum()) != ns
        or np.any(per_event == 0)
        or np.any(mask != headers["channel_mask"])
        or np.any(counts > RAW_MAX_SAMPLES_PER_CHANNEL)
    ):
        raise ValueError("Raw channel counts or mask do not match the batch")
    channels, ids = np.nonzero(present)
    per_channel_offsets = _offsets(np.bincount(channels, minlength=ne))
    channel_lengths = pa.ListArray.from_arrays(
        per_channel_offsets, pa.array(counts[present])
    )
    adc = np.ctypeslib.as_array(batch.samples, shape=(ns,)).copy()
    arrays = [
        pa.array(headers[name].copy())
        for name in (
            "event_counter",
            "trigger_time_tag",
            "board_id",
            "pattern",
            "channel_mask",
        )
    ]
    arrays.extend(
        [
            pa.array(present.sum(axis=1, dtype=np.uint32)),
            pa.array(headers["trigger_time_ns"].copy()),
            pa.array(headers["pc_time_ns"].copy()),
            pa.ListArray.from_arrays(
                per_channel_offsets, pa.array(ids.astype(np.uint8))
            ),
            channel_lengths,
            channel_lengths,
            pa.ListArray.from_arrays(_offsets(per_event), pa.array(adc)),
        ]
    )
    return pa.Table.from_arrays(arrays, schema=RAW_EVENT_SCHEMA), ne, ns


# Ordered (column name, Arrow type) definitions for metadata trees.  Builders
# omit a column when its reading is unavailable instead of writing a null.
RUN_INFO_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("formatVersion", pa.uint32()),
    ("runNumber", pa.uint32()),
    ("runType", pa.string()),
    ("operatorName", pa.string()),
    ("startTimeUnixNs", pa.uint64()),
    ("runNote", pa.string()),
    ("daqName", pa.string()),
    ("daqCommit", pa.string()),
    ("triggerSource", pa.string()),
    ("recordLengthSet", pa.uint32()),
    ("recordLengthReadback", pa.uint32()),
    ("postTriggerPercentSet", pa.uint32()),
    ("postTriggerPercentReadback", pa.uint32()),
    ("samplingRateMHz", pa.uint32()),
    ("adcBits", pa.uint32()),
    ("timeTagLsbNs", pa.float32()),
    ("timeTagBits", pa.uint32()),
    ("channelMask", pa.uint32()),
    ("selfTriggerChannelMask", pa.uint32()),
    ("triggerPolarity", pa.string()),
    ("filterEnabled", pa.bool_()),
    ("daqMaxSamplesPerChannel", pa.uint32()),
    ("boardModel", pa.string()),
    ("boardSerial", pa.string()),
    ("firmwareRoc", pa.string()),
    ("firmwareAmc", pa.string()),
    ("channelId", pa.list_(pa.uint8())),
    ("dcOffsetDacSet", pa.list_(pa.uint16())),
    ("dcOffsetDacReadback", pa.list_(pa.uint16())),
    ("triggerHeightMvSet", pa.list_(pa.float32())),
    ("triggerThresholdAdcSet", pa.list_(pa.uint16())),
    ("triggerThresholdAdcReadback", pa.list_(pa.uint16())),
    ("unavailableReadbacks", pa.list_(pa.string())),
)

RUN_SUMMARY_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("stopTimeUnixNs", pa.uint64()),
    ("nEventsRead", pa.uint64()),
    ("nEventsWritten", pa.uint64()),
    ("nEventsLostByCounter", pa.uint64()),
    ("nEventsDroppedByDaq", pa.uint64()),
    ("nSamplesWritten", pa.uint64()),
    ("nSamplesDropped", pa.uint64()),
    ("nChannelRecordsTruncated", pa.uint64()),
    ("nChannelRecordsAtAdcLimit", pa.uint64()),
    ("nReadoutErrors", pa.uint64()),
    ("endReason", pa.string()),
)


def build_metadata_table(
    fields: Sequence[tuple[str, pa.DataType]], values: Mapping[str, Any]
) -> pa.Table:
    """Build a one-row, explicitly typed table, omitting absent (None) fields."""
    table_fields: list[pa.Field] = []
    arrays: list[pa.Array] = []
    for name, value_type in fields:
        if name not in values or values[name] is None:
            continue
        table_fields.append(pa.field(name, value_type, nullable=False))
        arrays.append(pa.array([values[name]], type=value_type))
    return pa.Table.from_arrays(arrays, schema=pa.schema(table_fields))


def build_run_info_table(values: Mapping[str, Any]) -> pa.Table:
    return build_metadata_table(RUN_INFO_FIELDS, values)


def build_run_summary_table(values: Mapping[str, Any]) -> pa.Table:
    return build_metadata_table(RUN_SUMMARY_FIELDS, values)


def resolve_raw_file_path(
    file_path: str,
    run_number: int,
    add_date: bool,
    *,
    now: datetime | None = None,
) -> str:
    """Format/resolve the run-scoped path exactly once per run.

    ``{run_number}`` (including formats such as ``{run_number:06d}``) is
    substituted.  A path without a placeholder is accepted as the fixed
    run-scoped path supplied by the operator.  ``add_date`` is resolved by the
    producer so every message keeps the same path across midnight; the store
    must receive ``add_date=False`` afterwards.
    """
    if isinstance(run_number, bool) or not isinstance(run_number, int):
        raise TypeError(f"run_number must be an int, got {run_number!r}")
    if not 0 <= run_number <= 0xFFFFFFFF:
        raise ValueError(f"runNumber must fit uint32, got {run_number}")
    if not isinstance(file_path, str) or not file_path:
        raise ValueError("raw PyROOT file_path must be a non-empty string")

    path = file_path
    if "{" in path:
        try:
            path = path.format(run_number=run_number)
        except (KeyError, IndexError, ValueError) as exc:
            raise ValueError(
                f"invalid raw PyROOT file_path format {file_path!r}: {exc}"
            ) from exc
    if add_date:
        path = modify_file_path(path, True, None, date=now or datetime.now())
    return path
