from __future__ import annotations

from typing import TYPE_CHECKING, Optional, Tuple

from enrgdaq.cnc.handlers.base import CNCMessageHandler
from enrgdaq.cnc.models import (
    CNCMessage,
    CNCMessageReqReloadConfigs,
    CNCMessageResReloadConfigs,
)

if TYPE_CHECKING:
    from enrgdaq.cnc.base import SupervisorCNC


class ReqReloadConfigsHandler(CNCMessageHandler):
    """
    Handler for CNCMessageReqReloadConfigs messages.
    """

    def __init__(self, cnc: SupervisorCNC):
        """
        Initialize the handler.
        :param cnc: The SupervisorCNC instance.
        """
        super().__init__(cnc)

    def handle(
        self, sender_identity: bytes, msg: CNCMessageReqReloadConfigs
    ) -> Optional[Tuple[CNCMessage, bool]]:
        """
        Handles a reload configs request.
        :param sender_identity: The ZMQ identity of the message sender.
        :param msg: The reload configs request message.
        :return: A reload configs response message.
        """
        self._logger.info(f"Received reload configs request (dry_run={msg.dry_run}).")

        try:
            supervisor = self.cnc.supervisor
            if not supervisor:
                message = "Supervisor not available"
                self._logger.error(message)
                return CNCMessageResReloadConfigs(success=False, message=message), True

            result = supervisor.reload_configs(dry_run=msg.dry_run)
            message = (
                f"{'Would apply' if msg.dry_run else 'Applied'}: "
                f"{len(result.added)} added, {len(result.changed)} changed, "
                f"{len(result.removed)} removed, {len(result.errors)} errors"
            )
            return CNCMessageResReloadConfigs(
                success=not result.errors, message=message, result=result
            ), True

        except Exception as e:
            message = f"Error reloading configs: {str(e)}"
            self._logger.error(message, exc_info=True)
            return CNCMessageResReloadConfigs(success=False, message=message), True
