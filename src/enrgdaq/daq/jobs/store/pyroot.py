"""Write producer-shaped Arrow tables and named text objects to ROOT files."""

import os
from dataclasses import dataclass, field
from typing import Any, ClassVar

import numpy as np
import pyarrow as pa

from enrgdaq.daq.models import DAQJobConfig
from enrgdaq.daq.store.base import DAQJobStore
from enrgdaq.daq.store.models import DAQJobMessageStorePyArrow, DAQJobStoreConfigPyROOT
from enrgdaq.utils.file import modify_file_path

# Arrow type -> (ROOT leaf code, C++ vector element type).
TYPES = {
    pa.bool_(): ("O", None),
    pa.int8(): ("B", "char"),
    pa.uint8(): ("b", "unsigned char"),
    pa.int16(): ("S", "short"),
    pa.uint16(): ("s", "unsigned short"),
    pa.int32(): ("I", "int"),
    pa.uint32(): ("i", "unsigned int"),
    pa.int64(): ("L", "long long"),
    pa.uint64(): ("l", "unsigned long long"),
    pa.float32(): ("F", "float"),
    pa.float64(): ("D", "double"),
}
STRINGS = (pa.string(), pa.large_string())
COMPRESSION = {"ZLIB": 1, "LZMA": 2, "LZ4": 4, "ZSTD": 5}


def _check_name(name: str):
    if not name or any(c in name for c in "\x00/;:[]"):
        raise ValueError(f"Invalid ROOT name: {name!r}")


def _element_type(dtype: pa.DataType) -> str:
    if dtype in STRINGS:
        return "string"
    if dtype in TYPES and TYPES[dtype][1] is not None:
        return TYPES[dtype][1]
    raise ValueError(f"Unsupported Arrow list element type: {dtype}")


def _prepare(table: pa.Table) -> list:
    if not table.column_names or len(table.column_names) != len(
        set(table.column_names)
    ):
        raise ValueError("A ROOT tree needs unique column names")
    data = []
    for name, column in zip(table.column_names, table.columns):
        _check_name(name)
        dtype = column.type
        if column.null_count:
            raise ValueError(f"Column '{name}' contains null values")
        array = column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
        if dtype in TYPES:
            data.append(array.to_numpy(zero_copy_only=False))
        elif dtype in STRINGS:
            data.append(array)
        elif pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
            _element_type(dtype.value_type)
            offsets = array.offsets.to_numpy()
            values = array.values
            if values.slice(int(offsets[0]), int(offsets[-1] - offsets[0])).null_count:
                raise ValueError(f"Column '{name}' contains null list elements")
            if dtype.value_type not in STRINGS:
                values = values.to_numpy(zero_copy_only=False)
            data.append((offsets, values))
        else:
            raise ValueError(f"Unsupported Arrow type for '{name}': {dtype}")
    return data


def _fill(buffer: Any, data: Any, row: int):
    if isinstance(data, tuple):
        offsets, values = data
        start, end = int(offsets[row]), int(offsets[row + 1])
        if isinstance(values, np.ndarray):
            buffer.resize(end - start)
            if end != start:
                np.asarray(buffer)[:] = values[start:end]
        else:
            buffer.clear()
            for value in values.slice(start, end - start).to_pylist():
                buffer.push_back(value)
    elif isinstance(data, np.ndarray):
        buffer[0] = data[row]
    else:
        buffer.assign(data[row].as_py())


@dataclass
class _Tree:
    tree: Any
    schema: tuple
    buffers: list = field(default_factory=list)


@dataclass
class _File:
    file: Any
    compression: int
    trees: dict[str, _Tree] = field(default_factory=dict)
    text_keys: set[str] = field(default_factory=set)
    failed: bool = False


class DAQJobStorePyROOTConfig(DAQJobConfig):
    out_dir: str = "out/"


class DAQJobStorePyROOT(DAQJobStore):
    """One entry per Arrow row; one TFile per output path."""

    config_type = DAQJobStorePyROOTConfig
    config: DAQJobStorePyROOTConfig
    allowed_store_config_types: ClassVar = [DAQJobStoreConfigPyROOT]
    allowed_message_in_types: ClassVar = [DAQJobMessageStorePyArrow]

    def __init__(self, config: DAQJobStorePyROOTConfig, **kwargs):
        self._files: dict[str, _File] = {}
        self._closed_paths: set[str] = set()
        self._root = None
        super().__init__(config, **kwargs)

    @property
    def root(self):
        if self._root is None:
            import ROOT

            ROOT.gROOT.SetBatch(True)
            # ROOT's automatic TTree splitting closes the shared TFile.
            ROOT.TTree.SetMaxTreeSize(2**63 - 1)
            self._root = ROOT
        return self._root

    def handle_message(self, message: DAQJobMessageStorePyArrow) -> bool:
        if not super().handle_message(message):
            return False
        config = message.store_config.pyroot
        if config is None or not config.file_path:
            raise ValueError("PyROOT messages require a file path")
        path = os.path.realpath(
            os.path.join(
                self.config.out_dir,
                modify_file_path(config.file_path, config.add_date, message.tag),
            )
        )
        if path in self._closed_paths:
            raise ValueError(f"ROOT file was already closed: {path}")
        table = (
            message.get_table()
            if message.table is not None or message.handle is not None
            else None
        )
        state = self._files.get(path)
        try:
            algorithm = COMPRESSION.get(config.compression_type.upper())
            if algorithm is None or not 0 <= config.compression_level <= 99:
                raise ValueError("Invalid ROOT compression settings")
            compression = 100 * algorithm + config.compression_level
            if state is None:
                state = self._open_file(path, compression)
            elif state.compression != compression:
                raise ValueError(f"Cannot change compression for {path}")

            name = config.tree_name
            _check_name(name)
            if name in state.text_keys or name in config.text_objects:
                raise ValueError(f"Tree name '{name}' collides with a text object")
            for key, value in config.text_objects.items():
                _check_name(key)
                if key in state.trees or key in state.text_keys:
                    raise ValueError(f"ROOT text key '{key}' was already used")
                if not isinstance(value, str) or "\x00" in value:
                    raise ValueError(f"ROOT text '{key}' must be a string without NULs")

            if config.close_file:
                self._check_counts(state, config, table)
            data = _prepare(table) if table is not None else []
            state.file.cd()
            for key, value in config.text_objects.items():
                if self.root.TObjString(value).Write(key) <= 0:
                    raise OSError(f"Failed to write ROOT text key '{key}'")
                state.text_keys.add(key)
            if table is not None:
                self._write_rows(state, name, table, data)
            if config.close_file:
                self._close(path)
        except Exception:
            if state is not None:
                state.failed = True
                if config.close_file and path in self._files:
                    self._close(path)
            raise
        finally:
            # The ROOT copy must finish before a shared Arrow buffer can be reused.
            if table is not None:
                message.release()
        return True

    def _open_file(self, path: str, compression: int) -> _File:
        candidate = path
        base, ext = os.path.splitext(path)
        number = 1
        while os.path.lexists(candidate):
            candidate = f"{base}_{number}{ext}"
            number += 1
        os.makedirs(os.path.dirname(candidate), exist_ok=True)
        root_file = self.root.TFile.Open(candidate, "CREATE", "", compression)
        if not root_file or root_file.IsZombie():
            raise OSError(f"Could not create ROOT file {candidate}")
        state = self._files[path] = _File(root_file, compression)
        self._logger.info(f"Opened PyROOT file {candidate}")
        return state

    def _write_rows(self, state: _File, name: str, table: pa.Table, data: list):
        schema = tuple(zip(table.column_names, table.schema.types))
        tree = state.trees.get(name)
        if tree is None:
            root = self.root
            obj = root.TTree(name, name)
            obj.SetDirectory(state.file)
            root.SetOwnership(obj, False)
            tree = state.trees[name] = _Tree(obj, schema)
            for column, dtype in schema:
                if dtype in TYPES:
                    buffer = np.zeros(1, dtype=dtype.to_pandas_dtype())
                    branch = obj.Branch(column, buffer, f"{column}/{TYPES[dtype][0]}")
                else:
                    buffer = (
                        root.std.string()
                        if dtype in STRINGS
                        else root.std.vector(_element_type(dtype.value_type))()
                    )
                    branch = obj.Branch(column, buffer)
                if not branch:
                    raise OSError(f"Could not create branch {name}.{column}")
                tree.buffers.append(buffer)
        elif schema != tree.schema or len(tree.buffers) != len(schema):
            raise ValueError(f"Schema changed for tree '{name}'")
        for i in range(table.num_rows):
            for buffer, values in zip(tree.buffers, data):
                _fill(buffer, values, i)
            if tree.tree.Fill() < 0:
                raise OSError(f"Failed to fill ROOT tree '{name}'")

    @staticmethod
    def _check_counts(
        state: _File, config: DAQJobStoreConfigPyROOT, table: pa.Table | None
    ):
        if state.failed:
            raise ValueError("Cannot finalize a ROOT file after a failed write")
        for name, expected in config.expected_entries.items():
            tree = state.trees.get(name)
            actual = tree.tree.GetEntries() if tree is not None else 0
            if name == config.tree_name and table is not None:
                actual += table.num_rows
            elif tree is None:
                raise ValueError(f"Expected tree '{name}' is missing")
            if actual != expected:
                raise ValueError(
                    f"Tree '{name}' has {actual} entries; expected {expected}"
                )

    def _close(self, path: str):
        state = self._files.pop(path)
        self._closed_paths.add(path)
        try:
            if state.file.Write() < 0 or state.file.TestBit(
                self.root.TFile.kWriteError
            ):
                raise OSError(f"Failed to write ROOT file {path}")
        finally:
            state.file.Close()

    def __del__(self):
        for path in list(self._files):
            try:
                self._close(path)
            except Exception:
                self._logger.exception(f"Failed to close ROOT file {path}")
        super().__del__()
