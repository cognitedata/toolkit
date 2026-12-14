from typing import Literal, TypeAlias

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client._resource_base import BaseModelObject
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import NodeResponse

WorkerTaskUpdateStatus: TypeAlias = Literal["IN_PROGRESS", "FAILED", "FAILED_WITH_TERMINAL_ERROR", "COMPLETED"]

# CDF data items for data-aware task types, keyed by data spec collection name (e.g. 'default').
DataAwareItemCollection: TypeAlias = dict[str, list[NodeResponse]]


class WorkerTask(BaseModelObject):
    """A task acquired by an external worker through polling."""

    task_id: str
    task_type: str
    status: Literal["PENDING", "IN_PROGRESS"] | str
    workflow_external_id: str
    workflow_version: str
    engine_execution_id: str
    project_id: int
    input: dict[str, JsonValue]
    output: dict[str, JsonValue]
    items: DataAwareItemCollection | None = None
    token: str
    retry_count: int
    poll_count: int
    response_timeout_seconds: int
    respond_before: int | None = None


class WorkerTaskLease(BaseModelObject):
    """The response deadline of a polled task after its lease has been extended."""

    response_timeout_seconds: int
    respond_before: int | None = None
