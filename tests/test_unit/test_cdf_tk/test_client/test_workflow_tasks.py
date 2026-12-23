import json

import httpx2
import pytest
import respx

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.identifiers import NodeId, WorkflowVersionId
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_processing_item import (
    ProcessingItemAvgResult,
    ProcessingItemCountResult,
    ProcessingItemMinResult,
    ProcessingItemWrite,
    ProcessItemRequest,
)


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


WORKFLOW = WorkflowVersionId(workflow_external_id="my_wf", version="v1")
PROCESSING_ITEM = {
    "workflowExternalId": "my_wf",
    "workflowVersion": "v1",
    "itemSpace": "my_space",
    "itemExternalId": "node_1",
    "processingType": "RUN",
    "properties": {"data_aware": {"ProcessingItemsNew": {"processingStatus": "COMPLETED"}}},
}


@pytest.mark.usefixtures("disable_gzip")
class TestWorkflowProcessingItemsAPI:
    def _url(self, config: ToolkitClientConfig, action: str) -> str:
        return config.create_api_url(f"/workflows/my_wf/versions/v1/items/{action}")

    def test_process(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        route = respx_mock.post(self._url(toolkit_config, "process")).mock(
            return_value=httpx2.Response(200, json={"workflowExecutionId": "exec-1", "items": [PROCESSING_ITEM]})
        )

        result = toolkit_client.workflows.processing_items.process(
            [ProcessItemRequest(workflow_external_id="my_wf", version="v1", space="my_space", external_id="node_1")],
            nonce="abc",
            processing_type="DRY_RUN",
        )

        assert [r.workflow_execution_id for r in result] == ["exec-1"]
        assert json.loads(route.calls[0].request.content) == {
            "items": [{"space": "my_space", "externalId": "node_1"}],
            "authentication": {"nonce": "abc"},
            "processingType": "DRY_RUN",
        }

    def test_process_groups_by_workflow_version_and_chunks(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        response = httpx2.Response(200, json={"workflowExecutionId": "exec", "items": []})
        v1 = respx_mock.post(self._url(toolkit_config, "process")).mock(return_value=response)
        v2 = respx_mock.post(toolkit_config.create_api_url("/workflows/my_wf/versions/v2/items/process")).mock(
            return_value=response
        )
        items = [
            ProcessItemRequest(workflow_external_id="my_wf", version=version, space="my_space", external_id=f"n{i}")
            for version, count in [("v1", 1001), ("v2", 1)]
            for i in range(count)
        ]

        result = toolkit_client.workflows.processing_items.process(items, nonce="abc")

        assert len(result) == 3
        assert [len(json.loads(call.request.content)["items"]) for call in v1.calls] == [1000, 1]
        assert v2.call_count == 1

    def test_aggregate(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        respx_mock.post(self._url(toolkit_config, "aggregate")).mock(
            return_value=httpx2.Response(
                200, json={"aggregates": {"total": {"count": 42}, "first": {"min": 1.5}, "avg_time": {"avg": 3.0}}}
            )
        )

        result = toolkit_client.workflows.processing_items.aggregate(
            WORKFLOW,
            {
                "total": {"count": {}},
                "first": {"min": {"property": "processingStartTime"}},
                "avg_time": {"avg": {"property": "processingStartTime"}},
            },
        )

        assert result == {
            "total": ProcessingItemCountResult(count=42),
            "first": ProcessingItemMinResult(min=1.5),
            "avg_time": ProcessingItemAvgResult(avg=3.0),
        }

    def test_list_follows_cursor(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        route = respx_mock.post(self._url(toolkit_config, "list")).mock(
            side_effect=[
                httpx2.Response(200, json={"items": [PROCESSING_ITEM], "nextCursor": "next"}),
                httpx2.Response(200, json={"items": [PROCESSING_ITEM]}),
            ]
        )

        result = toolkit_client.workflows.processing_items.list(WORKFLOW, limit=None)

        assert len(result) == 2
        assert json.loads(route.calls[1].request.content) == {"limit": 1000, "cursor": "next"}

    def test_retrieve_and_write(
        self, toolkit_client: ToolkitClient, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        retrieve = respx_mock.post(self._url(toolkit_config, "byids")).mock(
            return_value=httpx2.Response(200, json={"items": [PROCESSING_ITEM]})
        )
        write = respx_mock.post(self._url(toolkit_config, "write")).mock(
            return_value=httpx2.Response(200, json={"items": [PROCESSING_ITEM]})
        )
        api = toolkit_client.workflows.processing_items

        retrieved = api.retrieve(WORKFLOW, [NodeId(space="my_space", external_id="node_1")])
        written = api.write(
            [
                ProcessingItemWrite(
                    workflow_external_id="my_wf",
                    version="v1",
                    space="my_space",
                    external_id="node_1",
                    action="ACCEPT",
                    comment="ok",
                )
            ]
        )

        assert retrieved[0].item_external_id == written[0].item_external_id == "node_1"
        assert json.loads(retrieve.calls[0].request.content) == {
            "items": [{"space": "my_space", "externalId": "node_1"}]
        }
        assert json.loads(write.calls[0].request.content) == {
            "items": [{"space": "my_space", "externalId": "node_1", "action": "ACCEPT", "comment": "ok"}]
        }

    def test_override_requires_properties(self) -> None:
        with pytest.raises(ValueError, match="properties is required"):
            ProcessingItemWrite(
                workflow_external_id="my_wf", version="v1", space="my_space", external_id="node_1", action="OVERRIDE"
            )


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
