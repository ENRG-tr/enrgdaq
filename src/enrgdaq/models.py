import logging
from copy import deepcopy
from enum import Enum

from msgspec import Struct, field


class LogVerbosity(str, Enum):
    """
    Enum representing the verbosity levels for logging.

    Used in DAQJobConfig.
    """

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"

    def to_logging_level(self) -> int:
        return logging._nameToLevel[self.value]


class SupervisorCNCConfig(Struct):
    """
    Configuration for the Command and Control (C&C) system.

    Attributes:
        verbosity (LogVerbosity): The verbosity level for logging.
        is_server (bool): Whether this supervisor instance is the C&C server.
        server_host (str): The hostname or IP address of the C&C server.
        rest_api_enabled (bool): Whether to enable the REST API server.
        rest_api_host (str): The hostname or IP address for the REST API server.
        rest_api_port (int): The port for the REST API server.
    """

    verbosity: LogVerbosity = LogVerbosity.INFO

    is_server: bool = False
    server_host: str = "localhost"
    server_port: int = 1638
    rest_api_enabled: bool = False
    rest_api_host: str = "localhost"
    rest_api_port: int = 8000


class SupervisorFederationConfig(Struct):
    """
    Configuration for federation between Supervisors.

    In a star topology:
    - The server supervisor exposes XPUB/XSUB endpoints that clients connect to
    - Client supervisors connect bidirectionally to the server

    Attributes:
        is_server (bool): Whether this supervisor is the server (central node).
        server_xpub_url (str | None): The XPUB URL exposed by the server.
        server_xsub_url (str | None): The XSUB URL exposed by the server.
        remote_server_xpub_url (str | None): The server's XPUB URL to subscribe to (for clients).
        remote_server_xsub_url (str | None): The server's XSUB URL to publish to (for clients).
    """

    is_server: bool = False
    # Server configuration - URLs to expose
    server_xpub_url: str | None = None
    server_xsub_url: str | None = None
    # Client configuration - URLs to connect to
    remote_server_xpub_url: str | None = None
    remote_server_xsub_url: str | None = None


class SupervisorHotReloadConfig(Struct):
    """
    Configuration for hot reloading DAQ job configs.

    Attributes:
        enabled (bool): Whether to watch the config directory for added, changed and removed job files.
        poll_interval_seconds (float): Time in seconds between scans of the config directory.
        stop_timeout_seconds (float): Time in seconds to wait for a job to stop before terminating it.
    """

    enabled: bool = False
    poll_interval_seconds: float = 2.0
    stop_timeout_seconds: float = 10.0


class SupervisorConfig(Struct, kw_only=True):
    """
    A configuration class for a supervisor.
    Attributes:
        verbosity (LogVerbosity): The verbosity level for logging.
        info (SupervisorInfo): The information of the supervisor.
        cnc (SupervisorCNCConfig | None): The configuration for the Command and Control (C&C) system.
        federation (SupervisorFederationConfig | None): The configuration for cross-supervisor federation.
        ring_buffer_size_mb (int): Size of the shared memory ring buffer in MB for zero-copy message transfer.
        ring_buffer_slot_size_kb (int): Size of each slot in the ring buffer in KB.
        hot_reload (SupervisorHotReloadConfig): The configuration for hot reloading DAQ job configs.
    """

    verbosity: LogVerbosity = LogVerbosity.INFO
    info: "SupervisorInfo"
    cnc: SupervisorCNCConfig | None = None
    federation: SupervisorFederationConfig | None = None

    # Ring buffer configuration for zero-copy PyArrow message transfer
    ring_buffer_size_mb: int = 256
    ring_buffer_slot_size_kb: int = 1 * 1024

    hot_reload: SupervisorHotReloadConfig = field(
        default_factory=SupervisorHotReloadConfig
    )

    def clone(self):
        return deepcopy(self)


class SupervisorInfo(Struct):
    """
    A class to represent the information of a supervisor.
    Attributes:
        supervisor_id (str): The unique identifier for the supervisor.
        supervisor_tags (list[str]): The tags associated with the supervisor.
    """

    supervisor_id: str
    supervisor_tags: list[str] = field(default_factory=list)


class RestartScheduleInfo(Struct):
    """Information about a restart schedule."""

    job: str
    restart_at: str


class ReloadResult(Struct, kw_only=True):
    """
    Result of a DAQ job config reload.

    Attributes:
        timestamp (str): ISO timestamp of the reload.
        dry_run (bool): Whether the reload only computed the changes without applying them.
        added (list[str]): Config files whose jobs were started.
        changed (list[str]): Config files whose jobs were restarted with the new config.
        removed (list[str]): Config files whose jobs were stopped.
        errors (dict[str, str]): Config files that could not be applied, with the reason. Their old job keeps running.
        supervisor_config_changed (bool): Whether supervisor.toml changed. It is not reloaded; restart the supervisor to apply it.
    """

    timestamp: str
    dry_run: bool = False
    added: list[str] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    errors: dict[str, str] = field(default_factory=dict)
    supervisor_config_changed: bool = False

    def has_changes(self) -> bool:
        return bool(
            self.added
            or self.changed
            or self.removed
            or self.errors
            or self.supervisor_config_changed
        )
