import builtins
from collections.abc import Iterable, Sequence

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client.cdf_client import PagedResponse, ResponseItems
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient, RequestMessage
from cognite_toolkit._cdf_tk.client.identifiers import NodeId, WorkflowVersionId
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_processing_item import (
    ProcessingItem,
    ProcessingItemAggregateResponse,
    ProcessingItemWrite,
    ProcessingType,
    ProcessItemsResponse,
)
from cognite_toolkit._cdf_tk.utils.collection import chunker_sequence


class WorkflowProcessingItemsAPI:
    """Data-aware endpoints for processing DMS items through a workflow version."""

    _ITEM_LIMIT = 1000

    def __init__(self, http_client: HTTPClient) -> None:
        self._http_client = http_client

    def _post(self, workflow: WorkflowVersionId, action: str, body: dict[str, JsonValue]) -> str:
        path = f"/workflows/{workflow.workflow_external_id}/versions/{workflow.version}/items/{action}"
        request = RequestMessage(
            endpoint_url=self._http_client.config.create_api_url(path), method="POST", body_content=body
        )
        return self._http_client.request_single_retries(request).get_success_or_raise(request).body

    @staticmethod
    def _dump_ids(items: Sequence[NodeId]) -> builtins.list[JsonValue]:
        return [{"space": item.space, "externalId": item.external_id} for item in items]

    def process(
        self,
        workflow: WorkflowVersionId,
        items: Sequence[NodeId],
        nonce: str,
        input: dict[str, JsonValue] | None = None,
        processing_type: ProcessingType | None = None,
    ) -> ProcessItemsResponse:
        """`Manually trigger processing of DMS items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/ProcessItems>`_

        Creates a workflow execution for the specified items, bypassing the trigger-based flow.

        Args:
            workflow: The data-aware workflow version to process the items with.
            items: The DMS items to process, at most 1000.
            nonce: The nonce of a root session used to run the workflow.
            input: Input data to the workflow.
            processing_type: RUN (default) or DRY_RUN. DRY_RUN skips writing results to DMS.

        Returns:
            The workflow execution ID and the processing items.
        """
        if len(items) > self._ITEM_LIMIT:
            raise ValueError(f"Cannot process more than {self._ITEM_LIMIT} items in one call, got {len(items)}.")
        body: dict[str, JsonValue] = {"items": self._dump_ids(items), "authentication": {"nonce": nonce}}
        if input is not None:
            body["input"] = input
        if processing_type is not None:
            body["processingType"] = processing_type
        return ProcessItemsResponse.model_validate_json(self._post(workflow, "process", body))

    def aggregate(
        self,
        workflow: WorkflowVersionId,
        aggregates: dict[str, JsonValue],
        filter: dict[str, JsonValue] | None = None,
    ) -> dict[str, dict[str, float]]:
        """`Compute metric aggregates over the processing items. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/AggregateProcessingItems>`_

        Args:
            workflow: The workflow version to aggregate processing items for.
            aggregates: Between 1 and 5 aggregates keyed by client-defined IDs, for example
                ``{"total": {"count": {}}, "first": {"min": {"property": "processingStartTime"}}}``.
            filter: Filter using the ``and``, ``or``, ``not``, ``equals``, ``in`` and ``range`` operators, with
                ``property`` given as a single field name such as ``processingStatus``.

        Returns:
            The aggregate results keyed by aggregate ID, for example ``{"total": {"count": 42}}``.
        """
        body: dict[str, JsonValue] = {"aggregates": aggregates}
        if filter is not None:
            body["filter"] = filter
        response = ProcessingItemAggregateResponse.model_validate_json(self._post(workflow, "aggregate", body))
        return response.aggregates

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
        body: dict[str, JsonValue] = {"limit": limit}
        if filter is not None:
            body["filter"] = filter
        if cursor is not None:
            body["cursor"] = cursor
        return PagedResponse[ProcessingItem].model_validate_json(self._post(workflow, "list", body))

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
        cursor: str | None = None
        remaining = limit
        while remaining is None or remaining > 0:
            page_limit = self._ITEM_LIMIT if remaining is None else min(remaining, self._ITEM_LIMIT)
            page = self.paginate(workflow, filter=filter, limit=page_limit, cursor=cursor)
            yield page.items
            if remaining is not None:
                remaining -= len(page.items)
            cursor = page.next_cursor
            if cursor is None:
                break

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
        return [item for page in self.iterate(workflow, filter=filter, limit=limit) for item in page]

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
        for chunk in chunker_sequence(items, self._ITEM_LIMIT):
            body: dict[str, JsonValue] = {"items": self._dump_ids(chunk)}
            if processing_type is not None:
                body["processingType"] = processing_type
            result.extend(ResponseItems[ProcessingItem].model_validate_json(self._post(workflow, "byids", body)).items)
        return result

    def write(self, workflow: WorkflowVersionId, items: Sequence[ProcessingItemWrite]) -> builtins.list[ProcessingItem]:
        """`Accept, reject, or override processing results. <https://api-docs.cognite.com/20230101-internal/tag/Data-aware/operation/WriteProcessingItems>`_

        Approved payloads are written back to DMS. Only applies to items in RUN processing state with the
        PENDING_REVIEW write status.

        Args:
            workflow: The workflow version the processing items belong to.
            items: The manual actions to apply.

        Returns:
            The updated processing items.
        """
        result: builtins.list[ProcessingItem] = []
        for chunk in chunker_sequence(items, self._ITEM_LIMIT):
            body: dict[str, JsonValue] = {"items": [item.dump() for item in chunk]}
            result.extend(ResponseItems[ProcessingItem].model_validate_json(self._post(workflow, "write", body)).items)
        return result
