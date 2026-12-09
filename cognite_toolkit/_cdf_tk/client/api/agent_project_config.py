"""Agent Project Config API for managing the Atlas AI project configuration.

Manages the project-wide singleton configuration (default orchestrator agent and
system agent extensions) via:
- GET  /api/v1/projects/{project}/ai/project-config
- POST /api/v1/projects/{project}/ai/project-config

Note: This is an internal/beta API requiring ``cdf-version: beta`` and may change in future releases.
"""

from collections.abc import Sequence

from cognite_toolkit._cdf_tk.client.cdf_client import CDFResourceAPI, Endpoint, PagedResponse
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient, ItemsSuccessResponse, RequestMessage, SuccessResponse
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import (
    AgentProjectConfigRequest,
    AgentProjectConfigResponse,
)


class AgentProjectConfigAPI(CDFResourceAPI[AgentProjectConfigResponse]):
    """API for managing the Atlas AI project configuration (default agent and system agent extensions)."""

    def __init__(self, http_client: HTTPClient) -> None:
        super().__init__(
            http_client=http_client,
            method_endpoint_map={
                "retrieve": Endpoint(method="GET", path="/ai/project-config", item_limit=1),
                "upsert": Endpoint(method="POST", path="/ai/project-config", item_limit=1),
            },
            api_version="beta",
        )

    def _validate_page_response(
        self, response: SuccessResponse | ItemsSuccessResponse
    ) -> PagedResponse[AgentProjectConfigResponse]:
        return PagedResponse[AgentProjectConfigResponse].model_validate_json(response.body)

    def retrieve(self) -> AgentProjectConfigResponse:
        """Retrieve the Atlas AI project configuration for the authenticated CDF project.

        Requires ``agentsAcl:RUN``.

        Returns:
            The singleton AgentProjectConfigResponse for the project.
        """
        endpoint = self._method_endpoint_map["retrieve"]
        request = RequestMessage(
            endpoint_url=self._make_url(endpoint.path),
            method=endpoint.method,
            api_version=self._api_version,
        )
        response = self._http_client.request_single_retries(request).get_success_or_raise(request)
        return self._validate_page_response(response).items[0]

    def upsert(self, items: Sequence[AgentProjectConfigRequest]) -> list[AgentProjectConfigResponse]:
        """Create or update the Atlas AI project configuration for the authenticated CDF project.

        Requires ``agentsProjectConfigAcl:WRITE`` (all scope) or legacy ``agentsAcl:WRITE`` (all scope).
        Replaces the stored ``defaultAgent`` and ``systemAgentExtensions`` values.

        Args:
            items: The project configurations to upsert.

        Returns:
            The updated AgentProjectConfigResponse objects.
        """
        return self._request_item_response(items, "upsert")
