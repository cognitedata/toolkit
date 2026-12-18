import json

import httpx2
import pytest
import respx

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig


@pytest.mark.usefixtures("disable_gzip")
class TestWorkflowTasksAPI:
    def test_update(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        route = respx_mock.post(toolkit_config.create_api_url("/workflows/tasks/task-1/update")).mock(
            return_value=httpx2.Response(200, json={"id": "task-1", "externalId": "my_task", "status": "COMPLETED"})
        )

        toolkit_client.workflows.tasks.update("task-1", "COMPLETED", output={"answer": 42})

        assert json.loads(route.calls[0].request.content) == {"status": "COMPLETED", "output": {"answer": 42}}


TASK_ID = "0e5b1c1e-0000-4000-8000-000000000001"
NODE = {
    "instanceType": "node",
    "space": "my_space",
    "externalId": "node_1",
    "version": 1,
    "createdTime": 0,
    "lastUpdatedTime": 0,
    "properties": {"my_space": {"MyView/v1": {"name": "pump"}}},
}


@pytest.mark.usefixtures("disable_gzip")
class TestWorkflowWorkersAPI:
    def test_poll_update_and_extend_lease(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        task = {
            "taskId": TASK_ID,
            "taskType": "myTask",
            "status": "IN_PROGRESS",
            "workflowExternalId": "my_wf",
            "workflowVersion": "v1",
            "engineExecutionId": "engine-1",
            "projectId": 123,
            "input": {},
            "output": {},
            "items": {"default": [NODE]},
            "token": "secret",
            "retryCount": 0,
            "pollCount": 1,
            "responseTimeoutSeconds": 120,
        }
        poll = respx_mock.post(f"{toolkit_config.base_url}/api/v1/workflows/workers/tasks/poll").mock(
            return_value=httpx2.Response(200, json={"items": [task]})
        )
        update = respx_mock.post(f"{toolkit_config.base_url}/api/v1/workflows/workers/tasks/update").mock(
            return_value=httpx2.Response(200, json={})
        )
        lease = respx_mock.post(f"{toolkit_config.base_url}/api/v1/workflows/workers/tasks/extendlease").mock(
            return_value=httpx2.Response(200, json={"responseTimeoutSeconds": 120, "respondBefore": 1000})
        )
        workers = toolkit_client.workflows.workers

        polled = workers.poll("myTask", limit=5)
        assert json.loads(poll.calls[0].request.content) == {"taskType": "myTask", "limit": 5}
        assert polled[0].items is not None

        workers.update(TASK_ID, "COMPLETED", items=polled[0].items)
        assert json.loads(update.calls[0].request.content) == {
            "taskId": TASK_ID,
            "status": "COMPLETED",
            "output": {},
            "items": {"default": [NODE]},
        }

        assert workers.extend_lease(TASK_ID).respond_before == 1000
        assert json.loads(lease.calls[0].request.content) == {"taskId": TASK_ID}
