import json

import httpx2
import pytest
import respx
from pydantic import ValidationError

from cognite_toolkit._cdf_tk.client import ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.api.agent_project_config import AgentProjectConfigAPI
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import (
    AgentProjectConfigRequest,
    AgentProjectConfigResponse,
    SystemAgentExtensionContentRequest,
)

_PROJECT_CONFIG_RESPONSE = {
    "externalId": "my-project",
    "defaultAgent": "data-scout",
    "systemAgentExtensions": [
        {
            "type": "draft",
            "additionalInstructions": "Try the new troubleshooting flow.",
            "additionalSkills": ["skill-troubleshoot"],
            "additionalSubagents": ["agent-helper"],
            "lastUpdatedOwner": "user:alice",
            "lastUpdatedTime": 1700000000000,
        },
        {
            "type": "published",
            "additionalInstructions": "Live overlay for the default agent.",
            "additionalSkills": ["skill-overview"],
            "additionalSubagents": [],
            "lastUpdatedOwner": "user:bob",
            "lastUpdatedTime": 1699000000000,
        },
    ],
    "lastUpdatedTime": 1700000000000,
}


class TestAgentProjectConfigAPI:
    @pytest.mark.usefixtures("disable_gzip")
    def test_retrieve_and_upsert(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> None:
        api = AgentProjectConfigAPI(HTTPClient(toolkit_config))
        url = api._make_url("/ai/project-config")
        respx_mock.get(url).mock(
            return_value=httpx2.Response(status_code=200, json={"items": [_PROJECT_CONFIG_RESPONSE]})
        )
        respx_mock.post(url).mock(
            return_value=httpx2.Response(status_code=200, json={"items": [_PROJECT_CONFIG_RESPONSE]})
        )

        retrieved = api.retrieve()
        request = AgentProjectConfigRequest(
            default_agent="data-scout",
            system_agent_extensions=[
                SystemAgentExtensionContentRequest(
                    type="draft",
                    additional_instructions="Try the new troubleshooting flow.",
                    additional_skills=["skill-troubleshoot"],
                    additional_subagents=["agent-helper"],
                )
            ],
        )
        upserted = api.upsert([request])

        assert {
            "retrieved": retrieved.dump(),
            "get_version": respx_mock.calls[0].request.headers["cdf-version"],
            "upserted": [item.dump() for item in upserted],
            "post_version": respx_mock.calls[1].request.headers["cdf-version"],
            "post_body": json.loads(respx_mock.calls[1].request.content),
        } == {
            "retrieved": _PROJECT_CONFIG_RESPONSE,
            "get_version": "beta",
            "upserted": [_PROJECT_CONFIG_RESPONSE],
            "post_version": "beta",
            "post_body": {
                "items": [
                    {
                        "defaultAgent": "data-scout",
                        "systemAgentExtensions": [
                            {
                                "type": "draft",
                                "additionalInstructions": "Try the new troubleshooting flow.",
                                "additionalSkills": ["skill-troubleshoot"],
                                "additionalSubagents": ["agent-helper"],
                            }
                        ],
                    }
                ]
            },
        }

    def test_as_request_resource_strips_server_and_audit_fields(self) -> None:
        response = AgentProjectConfigResponse.model_validate(_PROJECT_CONFIG_RESPONSE)
        request = response.as_request_resource()

        assert request.dump() == {
            "defaultAgent": "data-scout",
            "systemAgentExtensions": [
                {
                    "type": "draft",
                    "additionalInstructions": "Try the new troubleshooting flow.",
                    "additionalSkills": ["skill-troubleshoot"],
                    "additionalSubagents": ["agent-helper"],
                },
                {
                    "type": "published",
                    "additionalInstructions": "Live overlay for the default agent.",
                    "additionalSkills": ["skill-overview"],
                    "additionalSubagents": [],
                },
            ],
        }
        assert response.as_id() == request.as_id()

    def test_duplicate_extension_types_rejected(self) -> None:
        with pytest.raises(ValidationError, match="duplicate type values"):
            AgentProjectConfigRequest(
                system_agent_extensions=[
                    SystemAgentExtensionContentRequest(type="draft", additional_instructions="a"),
                    SystemAgentExtensionContentRequest(type="draft", additional_instructions="b"),
                ]
            )
