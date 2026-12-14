import builtins
from collections.abc import Iterable, Sequence
from urllib.parse import quote

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client.cdf_client import CDFResourceAPI, PagedResponse
from cognite_toolkit._cdf_tk.client.cdf_client.api import APIMethod, Endpoint
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient, ItemsSuccessResponse, RequestMessage, SuccessResponse
from cognite_toolkit._cdf_tk.client.identifiers import NodeId, WorkflowVersionId
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_processing_item import (
    ProcessingItem,
    ProcessingItemAggregateResponse,
    ProcessingItemAggregateResult,
    ProcessingItemWrite,
    ProcessingType,
    ProcessItemRequest,
    ProcessItemsResponse,
)


class WorkflowProcessingItemsAPI(CDFResourceAPI[ProcessingItem]):
    """Data-aware endpoints for processing DMS items through a workflow version."""

    def __init__(self, http_client: HTTPClient) -> None:
        items_path = "/workflows/{workflowExternalId}/versions/{version}/items"
        super().__init__(
            http_client=http_client,
            method_endpoint_map={
                "create": Endpoint(method="POST", path=f"{items_path}/process", item_limit=1000),
                "aggregate": Endpoint(method="POST", path=f"{items_path}/aggregate", item_limit=1),
                "list": Endpoint(method="POST", path=f"{items_path}/list", item_limit=1000),
                "retrieve": Endpoint(method="POST", path=f"{items_path}/byids", item_limit=1000),
                "update": Endpoint(method="POST", path=f"{items_path}/write", item_limit=1000),
            },
        )

    def _validate_page_response(
        self, response: SuccessResponse | ItemsSuccessResponse
    ) -> PagedResponse[ProcessingItem]:
        return PagedResponse[ProcessingItem].model_validate_json(response.body)

    def _path(self, method: APIMethod, workflow: WorkflowVersionId) -> str:
        return self._method_endpoint_map[method].path.format(
            workflowExternalId=quote(workflow.workflow_external_id, safe=""),
            version=quote(workflow.version, safe=""),
        )

    def _post(self, method: APIMethod, workflow: WorkflowVersionId, body: dict[str, JsonValue]) -> SuccessResponse:
        request = RequestMessage(
            endpoint_url=self._make_url(self._path(method, workflow)), method="POST", body_content=body
        )
        return self._http_client.request_single_retries(request).get_success_or_raise(request)

    @staticmethod
    def _dump_ids(items: Sequence[NodeId]) -> builtins.list[dict[str, JsonValue]]:
        return [{"space": item.space, "externalId": item.external_id} for item in items]

    def process(
        self,
        items: Sequence[ProcessItemRequest],
        nonce: str,
        input: dict[str, JsonValue] | None = None,
        processing_type: ProcessingType | None = None,
    ) -> builtins.list[ProcessItemsResponse]:
        """`Manually trigger processing of DMS items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/ProcessItems>`_

        Creates a workflow execution for the specified items, bypassing the trigger-based flow. Items are grouped
        by workflow version and sent in chunks of at most 1000 items, each chunk creating one workflow execution.

        Args:
            items: The DMS items to process, including the data-aware workflow version to process them with.
            nonce: The nonce of a root session used to run the workflow.
            input: Input data to the workflow.
            processing_type: RUN (default) or DRY_RUN. DRY_RUN skips writing results to DMS.

        Returns:
            The workflow execution ID and the processing items, one response per request sent.
        """
        extra_body: dict[str, JsonValue] = {"authentication": {"nonce": nonce}}
        if input is not None:
            extra_body["input"] = input
        if processing_type is not None:
            extra_body["processingType"] = processing_type
        result: builtins.list[ProcessItemsResponse] = []
        for (workflow_external_id, version), group in self._group_items_by_text_field(
            items, "workflow_external_id", "version"
        ).items():
            workflow = WorkflowVersionId(workflow_external_id=workflow_external_id, version=version)
            for response in self._chunk_requests(
                group,
                "create",
                serialization=self._serialize_items,
                extra_body=extra_body,
                endpoint_path=self._path("create", workflow),
            ):
                result.append(ProcessItemsResponse.model_validate_json(response.body))
        return result

    def aggregate(
        self,
        workflow: WorkflowVersionId,
        aggregates: dict[str, JsonValue],
        filter: dict[str, JsonValue] | None = None,
    ) -> dict[str, ProcessingItemAggregateResult]:
        """`Compute metric aggregates over the processing items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/AggregateProcessingItems>`_

        Args:
            workflow: The workflow version to aggregate processing items for.
            aggregates: Between 1 and 5 aggregates keyed by client-defined IDs, for example
                ``{"total": {"count": {}}, "first": {"min": {"property": "processingStartTime"}}}``.
            filter: Filter using the ``and``, ``or``, ``not``, ``equals``, ``in`` and ``range`` operators, with
                ``property`` given as a single field name such as ``processingStatus``.

        Returns:
            The aggregate results keyed by aggregate ID, for example
            ``{"total": ProcessingItemCountResult(count=42)}``. When no processing data exists yet, ``count``
            aggregates return 0 and the other aggregates are omitted.
        """
        body: dict[str, JsonValue] = {"aggregates": aggregates}
        if filter is not None:
            body["filter"] = filter
        response = self._post("aggregate", workflow, body)
        return ProcessingItemAggregateResponse.model_validate_json(response.body).aggregates

    def paginate(
        self,
        workflow: WorkflowVersionId,
        filter: dict[str, JsonValue] | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> PagedResponse[ProcessingItem]:
        """`List a page of processing items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/ListProcessingItems>`_

        Args:
            workflow: The workflow version to list processing items for.
            filter: Records filter on the processing item state properties.
            limit: Maximum number of items to return, between 1 and 1000.
            cursor: Cursor from a previous page.

        Returns:
            A page of processing items.
        """
        return self._paginate(
            limit=limit, cursor=cursor, body={"filter": filter}, endpoint_path=self._path("list", workflow)
        )

    def iterate(
        self,
        workflow: WorkflowVersionId,
        filter: dict[str, JsonValue] | None = None,
        limit: int | None = None,
    ) -> Iterable[builtins.list[ProcessingItem]]:
        """Iterate over pages of processing items.

        Args:
            workflow: The workflow version to list processing items for.
            filter: Records filter on the processing item state properties.
            limit: Maximum total number of items to return. None returns all.

        Returns:
            Iterable of pages of processing items.
        """
        return self._iterate(limit=limit, body={"filter": filter}, endpoint_path=self._path("list", workflow))

    def list(
        self,
        workflow: WorkflowVersionId,
        filter: dict[str, JsonValue] | None = None,
        limit: int | None = 100,
    ) -> builtins.list[ProcessingItem]:
        """`List processing items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/ListProcessingItems>`_

        Args:
            workflow: The workflow version to list processing items for.
            filter: Records filter on the processing item state properties.
            limit: Maximum number of items to return. None returns all.

        Returns:
            The processing items.
        """
        return self._list(limit=limit, body={"filter": filter}, endpoint_path=self._path("list", workflow))

    def retrieve(
        self,
        workflow: WorkflowVersionId,
        items: Sequence[NodeId],
        processing_type: ProcessingType | None = None,
    ) -> builtins.list[ProcessingItem]:
        """`Retrieve the processing state of DMS items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/RetrieveProcessingItems>`_

        Items without a processing state are omitted from the result.

        Args:
            workflow: The workflow version to retrieve processing items for.
            items: The DMS items to retrieve the processing state for.
            processing_type: RUN (default) or DRY_RUN processing state.

        Returns:
            The processing items.
        """
        result: builtins.list[ProcessingItem] = []
        for response in self._chunk_requests(
            items,
            "retrieve",
            serialization=self._dump_ids,
            extra_body=self._filter_out_none_values({"processingType": processing_type}),
            endpoint_path=self._path("retrieve", workflow),
        ):
            result.extend(self._validate_page_response(response).items)
        return result

    def write(self, items: Sequence[ProcessingItemWrite]) -> builtins.list[ProcessingItem]:
        """`Accept, reject, or override processing results. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/WriteProcessingItems>`_

        Approved payloads are written back to DMS. Only applies to items in RUN processing state with the
        PENDING_REVIEW write status. Items are grouped by workflow version and sent in chunks of at most 1000 items.

        Args:
            items: The manual actions to apply, including the workflow version the processing items belong to.

        Returns:
            The updated processing items.
        """
        result: builtins.list[ProcessingItem] = []
        for (workflow_external_id, version), group in self._group_items_by_text_field(
            items, "workflow_external_id", "version"
        ).items():
            workflow = WorkflowVersionId(workflow_external_id=workflow_external_id, version=version)
            result.extend(self._request_item_response(group, "update", endpoint=self._path("update", workflow)))
        return result
