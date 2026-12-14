from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client.cdf_client import ResponseItems
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient, RequestMessage
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_worker import (
    DataAwareItemCollection,
    WorkerTask,
    WorkerTaskLease,
    WorkerTaskUpdateStatus,
)


class WorkflowWorkersAPI:
    """Endpoints used by external workers to poll for and execute workflow tasks."""

    def __init__(self, http_client: HTTPClient) -> None:
        self._http_client = http_client

    def _post(self, path: str, body: dict[str, JsonValue]) -> str:
        # The worker endpoints are not scoped to a project, i.e., /api/v1/workflows/... not /api/v1/projects/...
        request = RequestMessage(
            endpoint_url=f"{self._http_client.config.base_url}/api/v1{path}", method="POST", body_content=body
        )
        return self._http_client.request_single_retries(request).get_success_or_raise(request).body

    def poll(self, task_type: str, limit: int = 1) -> list[WorkerTask]:
        """`Poll for tasks to be executed by a worker. <https://api-docs.cognite.com/20230101-internal/tag/Workers/operation/pollTasks>`_

        Args:
            task_type: The type of task to poll for.
            limit: The maximum number of tasks to return, between 1 and 100.

        Returns:
            The tasks acquired for processing.
        """
        body = self._post("/workflows/workers/tasks/poll", {"taskType": task_type, "limit": limit})
        return ResponseItems[WorkerTask].model_validate_json(body).items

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
        self._post("/workflows/workers/tasks/update", body)

    def extend_lease(self, task_id: str) -> WorkerTaskLease:
        """`Extend the lease of a polled task. <https://api-docs.cognite.com/20230101-internal/tag/Workers/operation/extendTaskLease>`_

        Each call extends the lease by 120 seconds, preventing the task from being made available for polling by
        other workers. It is recommended to call this every 60 seconds to maintain control of the task.

        Args:
            task_id: The ID of the polled task.

        Returns:
            The new response deadline of the task.
        """
        body = self._post("/workflows/workers/tasks/extendlease", {"taskId": task_id})
        return WorkerTaskLease.model_validate_json(body)
