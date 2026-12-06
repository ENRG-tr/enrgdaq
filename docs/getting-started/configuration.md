# Configuration

ENRGDAQ is configured entirely through TOML files. No code changes are required to
deploy an experiment. You just define jobs, storage, and system behavior in config files.

---

## How configuration works

The supervisor scans a directory for `.toml` files. Each file defines one DAQJob.
The `daq_job_type` field in each file maps to a Python class:

Under the hood, TOML sections become nested `msgspec.Struct` fields. A job
author defines a config class that inherits `DAQJobConfig`, and TOML keys
map directly to its fields.

---

## Supervisor-level config

The supervisor itself also has a config file at `supervisor.toml`.

```toml
[info]
supervisor_id = "lab-server-1"
supervisor_tags = ["production", "wcd"]

[federation]
is_server = true
server_xpub_url = "tcp://*:5560"
server_xsub_url = "tcp://*:5561"

[cnc]
is_server = true
rest_api_enabled = true
rest_api_host = "0.0.0.0"
rest_api_port = 8000

ring_buffer_size_mb = 256
ring_buffer_slot_size_kb = 1024
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `info.supervisor_id` | string | (required) | Unique name for this supervisor node |
| `info.supervisor_tags` | string[] | `[]` | Free-form tags for filtering |
| `federation.is_server` | bool | `false` | Accept connections from other supervisors |
| `federation.server_xpub_url` | string | — | XPUB endpoint to expose (server mode) |
| `federation.server_xsub_url` | string | — | XSUB endpoint to expose (server mode) |
| `cnc.is_server` | bool | `false` | Run the CNC command server |
| `cnc.server_host` | string | `"localhost"` | CNC server hostname/IP for client connections |
| `cnc.server_port` | int | `1638` | CNC ROUTER/DEALER protocol port |
| `cnc.rest_api_enabled` | bool | `false` | Enable the CNC REST API |
| `cnc.rest_api_host` | string | `"localhost"` | REST API bind address |
| `cnc.rest_api_port` | int | `8000` | REST API port |
| `ring_buffer_size_mb` | int | `256` | Shared memory ring buffer size in MB |
| `ring_buffer_slot_size_kb` | int | `1024` | Size of each ring buffer slot in KB |
| `hot_reload.enabled` | bool | `false` | Watch the config directory and apply job config changes without a restart (see [Hot reload](#hot-reload)) |
| `hot_reload.poll_interval_seconds` | float | `2.0` | Time between scans of the config directory |
| `hot_reload.stop_timeout_seconds` | float | `10.0` | Time to wait for a job to stop before it is terminated |

---

## DAQJob config (per-job)

Every job config TOML file must include at minimum:

```toml
daq_job_type = "DAQJobTest"
```

This tells the supervisor which Python class to instantiate. Beyond that,
each job type defines its own config fields.

### Common fields (inherited from `DAQJobConfig`)

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `daq_job_type` | string | (required) | Python class name of the DAQJob |
| `verbosity` | string | `"INFO"` | Log level: `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `daq_job_unique_id` | string or None | auto-generated | Unique identifier (None = auto-generated) |
| `use_shm_when_possible` | bool | `true` | Use shared memory for message transfer |
| `topics_to_subscribe` | string[] | `[]` | Extra ZMQ topics to subscribe to |

---

## Store configuration

Any job that produces data can include a `[store_config]` section. The system
automatically routes data to the matching store backend.

```toml
daq_job_type = "DAQJobMySensor"

[store_config.csv]
file_path = "sensor_readings.csv"
add_date = true

[store_config.hdf5]
file_path = "sensor_readings.h5"
add_date = true
dataset_name = "events"
```

A single job can write to **multiple stores simultaneously**. Just add more
`[store_config.*]` sections.

Also note that `store_config` is a convention: there are some jobs that use store_config alongside with e.g. waveform_store_config.

### Available store backends

| Backend | Config key | Best for |
|---------|-----------|----------|
| CSV | `store_config.csv` | Tabular data, human-readable, quick inspection |
| ROOT | `store_config.root` | High-energy physics analysis (CERN ecosystem) |
| HDF5 | `store_config.hdf5` | Large numerical datasets, hierarchical data |
| MySQL | `store_config.mysql` | Relational queries, web dashboards |
| Redis | `store_config.redis` | Real-time time-series, in-memory caching |
| Raw | `store_config.raw` | Binary blobs (camera images, raw waveforms) |
| Memory | `store_config.memory` | In-process buffering, no disk I/O |

### CSV store options

```toml
[store_config.csv]
file_path = "data.csv"
add_date = true          # Append date to filename (e.g., data_2026-01-01.csv). Default: false.
overwrite = false        # Append to file instead of overwriting
use_zstd = false         # Enable zstd streaming compression
```

### HDF5 store options

```toml
[store_config.hdf5]
file_path = "data.h5"
add_date = true
dataset_name = "events"  # HDF5 dataset name
```

### ROOT store options

```toml
[store_config.root]
file_path = "data.root"
add_date = true
tree_name = "events"
compression_type = "ZSTD"
compression_level = 5
```

### MySQL store options

```toml
[store_config.mysql]
table_name = "sensor_data"
```

MySQL connection parameters are set in the MySQL store job's own TOML config file (see [Storage Backends](../reference/storage-backends.md#mysql-store) for details).

### Redis store options

```toml
[store_config.redis]
key = "daq:sensor1"
key_expiration_days = 30  # Auto-delete keys older than N days. Default: None (never expire)
use_timeseries = true     # Use RedisTimeSeries module
```

### Raw store options

```toml
[store_config.raw]
file_path = "image.jpg"
add_date = true
overwrite = true          # Always overwrite (default for raw)
```

---

## Example: complete camera config

```toml
daq_job_type = "DAQJobCamera"
camera_device_index = 0
store_interval_seconds = 5
verbosity = "INFO"

[store_config.raw]
file_path = "camera_capture.jpg"
overwrite = true

[store_config.csv]
file_path = "movement_detection.csv"
add_date = true
```

This config:

- Opens camera index 0
- Saves a raw image every 5 seconds
- Logs movement detection events to a daily CSV

---

## Config discovery

The supervisor scans all `*.toml` files in the config directory. Each `.toml` file becomes
one DAQJob. You can organize configs however you like, but note that only files directly
in the specified directory are loaded (subdirectories are not scanned):

```
configs/run_42/
  supervisor.toml
  digitizer.toml
  camera.toml
  csv_store.toml
  root_store.toml
```

---

## Hot reload

DAQ job configs can be changed while the supervisor is running. Only the jobs whose
files changed are touched; everything else keeps running.

| Change on disk | What happens |
|----------------|--------------|
| New `.toml` file | Its job is started |
| Edited `.toml` file | Its job is stopped, and once it has exited, started again with the new config |
| Deleted `.toml` file | Its job is stopped and not restarted |
| Renamed `.toml` file | Treated as a delete plus a new file |
| Invalid `.toml` file | An error is logged and the current job keeps running; it is retried when the file changes |

There are two ways to trigger a reload.

**Polling.** Turn it on in `supervisor.toml`:

```toml
[hot_reload]
enabled = true
poll_interval_seconds = 2
stop_timeout_seconds = 10
```

A file is only acted on once it looks the same on two scans in a row, so half-written
files (editors, `scp`) are ignored until they are complete. With polling on, an invalid
file at startup is skipped instead of stopping the supervisor.

**On demand**, through the CNC REST API. This works whether polling is on or off:

```bash
# Show what would change
curl -X POST http://localhost:8000/clients/<client_id>/reload_configs \
  -H 'Content-Type: application/json' -d '{"dry_run": true}'

# Apply it
curl -X POST http://localhost:8000/clients/<client_id>/reload_configs \
  -H 'Content-Type: application/json' -d '{"dry_run": false}'
```

The response lists the `added`, `changed` and `removed` files and any `errors`. The last
reload that changed something is also shown as `last_reload` in the client status.

Notes:

- The old job always exits before the new one starts, so jobs holding hardware, serial
  ports or open files can be reloaded. A job that does not stop within
  `stop_timeout_seconds` is terminated.
- A job stopped through the CNC `stop_daqjob` command stays stopped until its file changes.
- Jobs started with `run_custom_daqjob` are not tied to a file and are never touched.
- `supervisor.toml` itself is not reloaded. A change to it is logged, and you need to
  restart the supervisor to apply it.
- Only configs are reloaded, not Python code. Jobs are forked from the supervisor, so a
  change to a job's code needs a full restart (`restart_daq`).

---

## Next steps

- [Creating a DAQJob](../guides/creating-daqjob.md) — define custom config fields for your job
- [Deployment](../guides/deployment.md) — multi-machine federation config
