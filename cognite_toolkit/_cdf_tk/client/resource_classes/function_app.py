"""Function apps are Cognite Functions that serve HTTP endpoints.

Based on the API specification at:
https://api-docs.cognite.com/20230101-beta/tag/Function-Apps
"""

from pathlib import Path
from typing import Literal, TypeAlias

from pydantic import Field, JsonValue

from cognite_toolkit._cdf_tk.client._resource_base import BaseModelObject, RequestResource, ResponseResource
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionRuntime

FunctionType: TypeAlias = Literal["classic", "functionApp"]
FunctionAppStatus: TypeAlias = Literal["queued", "deploying", "ready", "failed"]
FunctionAppRuntimeStatus: TypeAlias = Literal["running", "completed", "failed", "timeout", "concurrency_limit_exceeded"]
FunctionAppCallRuntimeStatus: TypeAlias = Literal["Completed", "Failed", "Timeout"]


class FunctionAppBase(BaseModelObject):
    """Fields shared by the function app request and response."""

    external_id: str
    name: str
    file_id: int
    description: str | None = None
    function_path: str | None = None
    runtime: FunctionRuntime | str | None = None
    cpu: float | None = None
    memory: float | None = None
    env_vars: dict[str, str] | None = None
    secrets: dict[str, str] | None = None
    metadata: dict[str, JsonValue] | None = None

    def as_id(self) -> ExternalId:
        return ExternalId(external_id=self.external_id)


class FunctionAppRequest(FunctionAppBase, RequestResource):
    """Request for creating a function app.

    The API rejects unknown fields, such as ``owner`` and ``functionType``, which are set by the server.
    """

    index_url: str | None = None
    extra_index_urls: list[str] | None = None
    # Not part of the request payload. Used to check which ACLs are needed to deploy the function code.
    data_set_id: int | None = Field(None, exclude=True)
    space: str | None = Field(None, exclude=True)
    # Local directory with the function code. Not part of the request payload.
    function_code: Path | None = Field(None, exclude=True)


class FunctionAppResponse(FunctionAppBase, ResponseResource[FunctionAppRequest]):
    """A function as returned by the function apps endpoints."""

    id: int
    status: FunctionAppStatus | str
    created_time: int
    created_by: str | None = None
    runtime_version: str | None = None
    error: dict[str, JsonValue] | None = None
    last_called: int | None = None
    function_type: FunctionType | str | None = None

    @classmethod
    def request_cls(cls) -> type[FunctionAppRequest]:
        return FunctionAppRequest


class FunctionAppCallResponse(BaseModelObject):
    """A function app call as returned by the retrieve call endpoint."""

    id: int
    function_id: int
    function_external_id: str
    runtime_status: FunctionAppRuntimeStatus | str
    start_time: int
    end_time: int | None = None
    response: JsonValue = None
    # A plain string message, unlike the CogniteError object returned when creating a call.
    error: str | None = None


class FunctionAppCallPayload(BaseModelObject):
    """The HTTP request forwarded to the function app.

    ``function_external_id`` selects the function app and is not part of the request body.
    """

    function_external_id: str = Field(exclude=True)
    path: str
    method: str
    body: dict[str, JsonValue] | None = None


class FunctionAppCallError(BaseModelObject):
    """API-level error of a function app call."""

    code: int
    message: str
    missing: list[dict[str, JsonValue]] | None = None
    duplicated: list[dict[str, JsonValue]] | None = None


class FunctionAppCallRuntimeResponse(BaseModelObject):
    """Result of a synchronous function app call."""

    call_id: int
    function_id: int
    runtime_status: FunctionAppCallRuntimeStatus | str
    response: dict[str, JsonValue] | None = None
    error: FunctionAppCallError | None = None
