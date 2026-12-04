import builtins
from collections.abc import Sequence

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client.api.instances import QUERY_ENDPOINT, MultiWrappedInstancesAPI, WrappedInstancesAPI
from cognite_toolkit._cdf_tk.client.cdf_client import PagedResponse, ResponseItems
from cognite_toolkit._cdf_tk.client.http_client import (
    HTTPClient,
    ItemsSuccessResponse,
    RequestMessage,
    SuccessResponse,
)
from cognite_toolkit._cdf_tk.client.identifiers import InstanceDefinitionId, NodeId
from cognite_toolkit._cdf_tk.client.resource_classes.apm_config_v1 import (
    APM_CONFIG_SPACE,
    APMConfigRequest,
    APMConfigResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling._query import (
    QueryNodeExpression,
    QueryNodeTableExpression,
    QueryRequest,
    QueryResponseUntyped,
    QuerySelect,
    QuerySelectSource,
    QueryThrough,
)
from cognite_toolkit._cdf_tk.client.resource_classes.infield import (
    DataExplorationConfig,
    InFieldCDMLocationConfigRequest,
    InFieldCDMLocationConfigResponse,
    InFieldLocationConfig,
    InFieldLocationConfigRequest,
    InFieldLocationConfigResponse,
)
from cognite_toolkit._cdf_tk.utils.collection import chunker_sequence


class InfieldConfigAPI(MultiWrappedInstancesAPI[InFieldLocationConfigRequest, InFieldLocationConfigResponse]):
    _LOCATION_REF = "locationConfig"
    _EXPLORATION_REF = "dataExplorationConfig"

    def __init__(self, http_client: HTTPClient) -> None:
        # 500 is chosen as 1000 is the maximum for nodes, and each location config consists of 1 or 2 nodes
        super().__init__(http_client, query_chunk=500)
        self._in_filter_chunk = 100  # The maximum number of items to include in an In filter in a query

    def _retrieve_query(self, items: Sequence[InstanceDefinitionId]) -> QueryRequest:
        return self._build_query(
            {"instanceReferences": [item.dump(include_instance_type=False) for item in items]}, limit=len(items)
        )

    def _build_query(self, filter_: dict[str, JsonValue], limit: int) -> QueryRequest:
        return QueryRequest(
            with_={
                self._LOCATION_REF: QueryNodeExpression(
                    limit=limit,
                    nodes=QueryNodeTableExpression(filter=filter_),
                ),
                self._EXPLORATION_REF: QueryNodeExpression(
                    nodes=QueryNodeTableExpression(
                        from_="locationConfig",
                        direction="outwards",
                        through=QueryThrough(
                            source=InFieldLocationConfig.VIEW_ID,
                            identifier="dataExplorationConfig",
                        ),
                    ),
                ),
            },
            select={
                self._LOCATION_REF: QuerySelect(
                    sources=[QuerySelectSource(source=InFieldLocationConfig.VIEW_ID, properties=["*"])],
                ),
                self._EXPLORATION_REF: QuerySelect(
                    sources=[QuerySelectSource(source=DataExplorationConfig.VIEW_ID, properties=["*"])],
                ),
            },
            root=self._LOCATION_REF,
        )

    def _validate_query_response(
        self, query_response: QueryResponseUntyped
    ) -> builtins.list[InFieldLocationConfigResponse]:
        exploration_config_results = (
            DataExplorationConfig.model_validate(item) for item in query_response.items.get(self._EXPLORATION_REF, [])
        )
        exploration_config_map = {(item.space, item.external_id): item for item in exploration_config_results}
        results: builtins.list[InFieldLocationConfigResponse] = []
        for item in query_response.items.get(self._LOCATION_REF, []):
            location_config = InFieldLocationConfigResponse.model_validate(item)
            exploration_config = location_config.data_exploration_config
            if exploration_config is not None:
                location_config.data_exploration_config = exploration_config_map.get(
                    (exploration_config.space, exploration_config.external_id), exploration_config
                )
            results.append(location_config)
        return results

    def list_by_root_location(
        self, root_location_external_ids: Sequence[str]
    ) -> builtins.list[InFieldLocationConfigResponse]:
        """List InField location configs whose rootLocationExternalId is in the given list.

        Args:
            root_location_external_ids: Root location external IDs to match.

        Returns:
            List of matching InFieldLocationConfigResponse objects.
        """
        view_id = InFieldLocationConfig.VIEW_ID
        results: builtins.list[InFieldLocationConfigResponse] = []
        for chunk in chunker_sequence(list(dict.fromkeys(root_location_external_ids)), self._in_filter_chunk):
            filter_: dict[str, JsonValue] = {
                "in": {
                    "property": [view_id.space, f"{view_id.external_id}/{view_id.version}", "rootLocationExternalId"],
                    "values": list(chunk),
                }
            }
            query = self._build_query(filter_, limit=QUERY_ENDPOINT.item_limit)
            request = RequestMessage(
                endpoint_url=self._http_client.config.create_api_url(QUERY_ENDPOINT.path),
                method=QUERY_ENDPOINT.method,
                body_content=query.dump(),
            )
            response = self._http_client.request_single_retries(request)
            success = response.get_success_or_raise(request)
            results.extend(self._validate_query_response(QueryResponseUntyped.model_validate_json(success.body)))
        return results


class InFieldCDMConfigAPI(WrappedInstancesAPI[NodeId, InFieldCDMLocationConfigResponse]):
    def __init__(self, http_client: HTTPClient) -> None:
        super().__init__(http_client, InFieldCDMLocationConfigRequest.VIEW_ID)

    def _validate_response(self, response: SuccessResponse) -> ResponseItems[NodeId]:
        return ResponseItems[NodeId].model_validate_json(response.body)

    def _validate_page_response(
        self, response: SuccessResponse | ItemsSuccessResponse
    ) -> PagedResponse[InFieldCDMLocationConfigResponse]:
        return PagedResponse[InFieldCDMLocationConfigResponse].model_validate_json(response.body)

    def list(self, limit: int | None = 100) -> builtins.list[InFieldCDMLocationConfigResponse]:
        """List all in-field CDM configs.

        Args:
            limit: Maximum number of items to return. If None, all items are returned.
        Returns:
            List of InFieldCDMLocationConfigResponse objects.
        """
        return super()._list_instances(instance_type="node", limit=limit)


class APMConfigAPI(WrappedInstancesAPI[NodeId, APMConfigResponse]):
    def __init__(self, http_client: HTTPClient) -> None:
        super().__init__(http_client, APMConfigRequest.VIEW_ID)

    def _validate_response(self, response: SuccessResponse) -> ResponseItems[NodeId]:
        return ResponseItems[NodeId].model_validate_json(response.body)

    def _validate_page_response(
        self, response: SuccessResponse | ItemsSuccessResponse
    ) -> PagedResponse[APMConfigResponse]:
        return PagedResponse[APMConfigResponse].model_validate_json(response.body)

    def list(self, limit: int | None = 100) -> builtins.list[APMConfigResponse]:
        """List all APM configs.

        Args:
            limit: Maximum number of items to return. If None, all items are returned.

        Returns:
            List of APMConfigResponse objects.
        """
        return super()._list_instances(spaces=[APM_CONFIG_SPACE], instance_type="node", limit=limit)


class InfieldAPI:
    def __init__(self, http_client: HTTPClient) -> None:
        self._http_client = http_client
        self.apm_config = APMConfigAPI(http_client)
        self.config = InfieldConfigAPI(http_client)
        self.cdm_config = InFieldCDMConfigAPI(http_client)
