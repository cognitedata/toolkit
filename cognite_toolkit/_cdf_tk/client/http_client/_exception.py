from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.exceptions import ToolkitUserAPIError

if TYPE_CHECKING:
    from cognite_toolkit._cdf_tk.client.http_client._data_classes import FailedResponse, RequestMessage


class ToolkitAPIError(Exception):
    """Base class for all exceptions raised by the Cognite Toolkit API client."""

    def __init__(
        self,
        message: str,
        missing: list[dict[str, JsonValue]] | None = None,
        duplicated: list[dict[str, JsonValue]] | None = None,
        code: int | None = None,
        is_auto_retryable: bool | None = None,
        request: "RequestMessage | None " = None,
        response: "FailedResponse | None " = None,
        debug_file: Path | None = None,
        x_request_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.missing = missing
        self.duplicated = duplicated
        self.code = code
        self.is_auto_retryable = is_auto_retryable
        self.request = request
        self.response = response
        # Path to a file with additional debug information (e.g. a query plan/profile) written to disk,
        # for errors too large to include in a log message directly.
        self.debug_file = debug_file
        self.x_request_id = x_request_id

    def as_debug_dict(self) -> dict[str, Any]:
        debug_info: dict[str, Any] = {}
        if self.request:
            debug_info["url"] = self.request.endpoint_url
            debug_info["method"] = self.request.method
            debug_info["statusAttempts"] = self.request.status_attempt
            debug_info["retriedStatusCodes"] = self.request.retried_status_codes
            debug_info["readAttempts"] = self.request.read_attempt
            debug_info["connectAttempts"] = self.request.connect_attempt
            if self.request.parameters:
                debug_info["requestParameters"] = self.request.parameters
            if self.request.body_content:
                debug_info["requestBody"] = self.request.body_content
            elif self.request.data_content:
                debug_info["requestBody"] = "<bytes>"
        debug_info["errorMessage"] = self.message
        if self.code:
            debug_info["statusCode"] = self.code
        if self.is_auto_retryable is not None:
            debug_info["isAutoRetryable"] = self.is_auto_retryable
        if self.missing is not None:
            debug_info["missing"] = self.missing
        if self.duplicated is not None:
            debug_info["duplicated"] = self.duplicated

        return debug_info

    def as_user_error(self) -> ToolkitUserAPIError:
        """This will create a ToolkitUserAPIError which unlike this error will be handled
        by the Toolkit CLI.

        If the ToolkitAPIError is uncaught it will be treated as a bug in Toolkit by the CLI.
        """
        return ToolkitUserAPIError(str(self))
