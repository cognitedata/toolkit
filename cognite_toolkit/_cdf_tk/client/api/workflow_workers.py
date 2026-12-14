from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client.cdf_client import CDFResourceAPI, PagedResponse
from cognite_toolkit._cdf_tk.client.cdf_client.api import Endpoint
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient, ItemsSuccessResponse, RequestMessage, SuccessResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_worker import (
    DataAwareItemCollection,
    WorkerTask,
    WorkerTaskLease,
    WorkerTaskUpdateStatus,
)


class WorkflowWorkersAPI(CDFResourceAPI[WorkerTask]):
    """Endpoints used by external workers to poll for and execute workflow tasks."""

    def __init__(self, http_client: HTTPClient) -> None:
        super().__init__(
            http_client=http_client,
            method_endpoint_map={
                "list": Endpoint(method="POST", path="/workflows/workers/tasks/poll", item_limit=100),
                "update": Endpoint(method="POST", path="/workflows/workers/tasks/update", item_limit=1),
            },
        )

    def _make_url(self, path: str = "") -> str:
        # The worker endpoints are not scoped to a project, i.e., /api/v1/workflows/... not /api/v1/projects/...
        return f"{self._http_client.config.base_url}/api/v1{path}"

    def _validate_page_response(self, response: SuccessResponse | ItemsSuccessResponse) -> PagedResponse[WorkerTask]:
        return PagedResponse[WorkerTask].model_validate_json(response.body)

    def _post(self, path: str, body: dict[str, JsonValue]) -> SuccessResponse:
        request = RequestMessage(
            endpoint_url=self._make_url(path),
            method="POST",
            body_content=body,
            disable_gzip=self._disable_gzip,
            api_version=self._api_version,
        )
        return self._http_client.request_single_retries(request).get_success_or_raise(request)

    def poll(self, task_type: str, limit: int = 1) -> list[WorkerTask]:
        """`Poll for tasks to be executed by a worker. <https://api-docs.cognite.com/20230101-internal/tag/Workers/operation/pollTasks>`_

        Args:
            task_type: The type of task to poll for.
            limit: The maximum number of tasks to return, between 1 and 100.

        Returns:
            The tasks acquired for processing.
        """
        endpoint = self._method_endpoint_map["list"]
        if not 0 < limit <= endpoint.item_limit:
            raise ValueError(f"Limit must be between 1 and {endpoint.item_limit}, got {limit}.")
        response = self._post(endpoint.path, {"taskType": task_type, "limit": limit})
        return self._validate_page_response(response).items

    def update(
        self,
        task_id: str,
        status: WorkerTaskUpdateStatus,
        output: dict[str, JsonValue] | None = None,
        items: DataAwareItemCollection | None = None,
        callback_after_seconds: int | None = None,
        reason_for_incompletion: str | None = None,
    ) -> None:
        """`Update a polled task with the state of the task execution. <https://api-docs.cognite.com/20230101-internal/tag/Workers/operation/updateTask>`_

        Args:
            task_id: The ID of the polled task.
            status: The status of the task execution.
            output: The output of the task execution. Defaults to an empty object.
            items: Updated CDF data items for data-aware task types, keyed by data spec collection name.
            callback_after_seconds: Seconds to wait before the task can be polled again. Only used for IN_PROGRESS.
            reason_for_incompletion: The reason for the task being in a failed state.
        """
        body: dict[str, JsonValue] = {"taskId": task_id, "status": status, "output": output or {}}
        if items is not None:
            body["items"] = {name: [node.dump() for node in nodes] for name, nodes in items.items()}
        if callback_after_seconds is not None:
            body["callbackAfterSeconds"] = callback_after_seconds
        if reason_for_incompletion is not None:
            body["reasonForIncompletion"] = reason_for_incompletion
        self._post(self._method_endpoint_map["update"].path, body)

    def extend_lease(self, task_id: str) -> WorkerTaskLease:
        """`Extend the lease of a polled task. <https://api-docs.cognite.com/20230101-internal/tag/Workers/operation/extendTaskLease>`_

        Each call extends the lease by 120 seconds, preventing the task from being made available for polling by
        other workers. It is recommended to call this every 60 seconds to maintain control of the task.

        Args:
            task_id: The ID of the polled task.

        Returns:
            The new response deadline of the task.
        """
        response = self._post("/workflows/workers/tasks/extendlease", {"taskId": task_id})
        return WorkerTaskLease.model_validate_json(response.body)
