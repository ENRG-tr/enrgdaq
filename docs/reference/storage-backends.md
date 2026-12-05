# Storage Backends

ENRGDAQ supports eight storage backends. Each runs as a separate DAQJob
process. The PyROOT backend requires CERN ROOT with bindings for the same
Python interpreter as the store job.

---

## Backend comparison

| Backend | Config key | Format | Best for |
|---------|-----------|--------|----------|
| CSV | `store_config.csv` | Text (comma-separated) | Quick inspection, spreadsheets, lightweight logging |
| ROOT | `store_config.root` | Binary (CERN ROOT) | High-energy physics analysis, TTree-based workflows |
| PyROOT | `store_config.pyroot` | Binary (CERN ROOT) | TTrees with native vector branches and file metadata |
| HDF5 | `store_config.hdf5` | Binary (HDF5) | Large numerical datasets, hierarchical organization |
| MySQL | `store_config.mysql` | Relational database | Long-term storage, SQL queries, web dashboards |
| Redis | `store_config.redis` | In-memory key-value | Real-time dashboards, time-series, caching |
| Raw | `store_config.raw` | Binary (raw bytes) | Images, waveforms, binary blobs |
| Memory | `store_config.memory` | In-process dict | Testing, in-memory buffering, no disk I/O |

---

## CSV Store

Writes tabular data to CSV files. Supports PyArrow native CSV writing
(fast path) and Python csv.writer (slow path for tabular messages).

### Performance notes

- PyArrow messages use `pa_csv.write_csv()` directly — columnar, no row iteration
- Tabular messages use Python's `csv.writer` — slower, but flexible
- zstd streaming compression available (`use_zstd = true`)

### Features

- Date-appended filenames (`data_2026-01-01.csv`)
- Append or overwrite modes
- zstd frame-level compression for crash-safe streaming
- Auto-creates output directories

---

## ROOT Store

Writes data as ROOT TTrees using `uproot`. The standard format in
high-energy and nuclear physics.

### Configuration

```toml
[store_config.root]
file_path = "events.root"
add_date = true
tree_name = "Events"
compression_type = "ZSTD"     # ZLIB, LZMA, LZ4, ZSTD
compression_level = 5
```

### Features

- Compatible with CERN ROOT analysis frameworks
- ZSTD compression with configurable level
- Branch-per-key in the TTree

---

## PyROOT Store

Start a `DAQJobStorePyROOT` job with `configs/examples/store_pyroot.toml`.
The producer sends an Arrow table and sets `store_config.pyroot.file_path` and
`tree_name` for the destination. The store writes one entry per Arrow row.
Numeric and Boolean columns become ROOT leaves. String columns become
`std::string` branches, and list columns become `std::vector` branches.

The first table fixes the branch types for that tree. A typed empty table can
create a tree with no entries. Use empty lists for empty vectors. The store
rejects null values and schema changes instead of guessing their meaning.

Multiple trees can share one file. To add named `TObjString` objects, set
`text_objects` on the message that creates a metadata tree. An end-of-run
message can set `expected_entries` to check row counts in other trees and
`close_file` to close the shared file after a successful write.

### CAEN raw recorder

Use `configs/examples/caen_digitizer_pyroot.toml` for standard V1751/VX1751
waveform acquisition. Set a new run number for each run. Start the PyROOT job
before capture. Stop the digitizer job while the PyROOT job is still running,
so PyROOT can receive the last batch and summary.

- `events` stores the hardware header and one concatenated ADC vector per
  trigger. `channelId` and `channelNSamples` locate each channel in that vector.
  Neither software cut applies to raw recording. The hardware trigger still
  applies. Existing non-PyROOT output keeps its previous filtering behavior.
- The startup message writes `runInfo`, the input TOML as `daqConfig`, and
  `formatDescription`. `runInfo` records available readbacks and requested
  settings. The recorder omits unavailable metadata and does not create
  an HV log or measure dead time.
- The last message writes `runSummary` once. If the writer misses a counted
  batch, it does not write a successful summary. An interrupted run can have
  no summary. Check the summary and recorded counts before using the run.

The event table uses the `triggerTimeTag` hardware word and a derived trigger
time in `triggerTimeNs`. Neither field timestamps the first sample. For the
standard waveform configuration, a raw tick is 8 ns; the tag resolution is
16 ns. `pcTimeNs` is a Unix clock reading during readout.

Measure the sustained trigger rate and file write rate on the target system
before you use raw recording for a physics run. Raw recording sends more data
than the filtered path. The PUB/SUB transport does not guarantee delivery.

---

## HDF5 Store

Writes to HDF5 files using `h5py`. Ideal for large structured datasets
with hierarchical grouping.

### Configuration

```toml
[store_config.hdf5]
file_path = "data.h5"
add_date = true
dataset_name = "events"
```

### Features

- Date-appended filenames
- Named datasets within the HDF5 file
- Compatible with pandas `read_hdf()`, h5py, PyTables

---

## MySQL Store

Writes data to a MySQL/MariaDB database. Useful for long-term storage
with SQL querying.

### Configuration

```toml
[store_config.mysql]
table_name = "sensor_data"
```

Connection parameters are set in the MySQL store job's own TOML config file:

```toml
# configs/store_mysql.toml
daq_job_type = "DAQJobStoreMySQL"
host = "localhost"
user = "root"
password = ""
database = "enrgdaq"
port = 3306
```

### Features

- Direct INSERT statements into existing tables (tables must be created beforehand)
- Values are inserted as parameterized `%s` placeholders — no column type inference
- Single-row inserts per message row (no batch `executemany`)

---

## Redis Store

Writes to Redis, with optional RedisTimeSeries support for real-time
monitoring dashboards.

### Configuration

```toml
[store_config.redis]
key = "daq:sensor1"
key_expiration_days = 30
use_timeseries = true
```

### Features

- Key prefixing (`daq:sensor1.temperature`)
- Optional TTL (auto-delete old keys)
- RedisTimeSeries integration for Grafana dashboards
- Pipeline batching for throughput

---

## Raw Store

Writes raw bytes directly to files. Used for binary data like camera
images and digitizer waveforms.

### Configuration

```toml
[store_config.raw]
file_path = "image.jpg"
add_date = true
overwrite = true
```

### Features

- Append or overwrite modes
- Date-appended filenames
- No formatting overhead — bytes go directly to disk

---

## Memory Store

Stores data in a Python dictionary in the store process's memory.
Useful for testing, in-memory buffering, or when disk I/O is not needed.

### Configuration

```toml
[store_config.memory]
# No required fields — store everything in memory
```

### Features

- Zero I/O — all data stays in RAM
- Accessible via the store job's API
- The `dispose_after_n_entries` config field exists but is not currently implemented
- `void_data` is set on the job config, not inside `[store_config.memory]` as the TOML nesting might suggest

---

## Choosing a backend

| Scenario | Recommended backend |
|----------|-------------------|
| Quick inspection during development | CSV |
| Physics analysis (CERN ROOT ecosystem) | ROOT |
| Large-scale numerical analysis (Python) | HDF5 |
| Long-term catalog with SQL queries | MySQL |
| Real-time dashboards (Grafana) | Redis |
| Camera images, raw waveforms | Raw |
| Unit testing, buffering | Memory |

You can use **multiple backends simultaneously** for the same data.
A single DAQJob can write to CSV for inspection AND ROOT for analysis:

```toml
[store_config.csv]
file_path = "data.csv"

[store_config.root]
file_path = "data.root"
add_date = true
tree_name = "Events"
```

---

## Next steps

- [Creating a Store Backend](../guides/creating-store-backend.md) — build a custom store
- [Message Flow](message-flow.md) — how messages reach stores
